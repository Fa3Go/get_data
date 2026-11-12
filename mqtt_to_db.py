"""
訂閱 MQTT broker（即 MQTTX 連線的那台）上的主題，並把收到的訊息寫入資料庫。

每則訊息都會原樣存進 mqtt_messages。使用 MySQL 且資料庫裡有 devices 表時
（即 power_monitoring_mqtt），還會依主題找出對應的電表，把 JSON 內的數值
寫進 measurements（device_latest 由資料庫的 trigger 自動更新）。

支援資料庫：MySQL / MariaDB（DB_TYPE=mysql）、SQLite（DB_TYPE=sqlite，只存原始訊息）
設定全部放在同目錄的 .env 檔（參考 .env.example）。

執行：.venv/bin/python mqtt_to_db.py
"""
import json
import logging
import math
import os
import signal
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

# 從程式所在目錄讀取 .env，所以不管在哪個目錄執行都找得到
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

# ---------- 設定 ----------
# 所有設定都來自 .env，沒填的項目使用這裡的預設值
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
# 留空時轉成 None，代表不用帳號密碼登入
MQTT_USERNAME = os.getenv("MQTT_USERNAME") or None
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD") or None
# 預設值包含 PID，每次啟動都不同，避免和其他連線的 client id 衝突
MQTT_CLIENT_ID = os.getenv("MQTT_CLIENT_ID", f"mqtt_to_db_{os.getpid()}")
# 多個主題用逗號分隔，可用萬用字元 + 和 #
MQTT_TOPICS = [t.strip() for t in os.getenv("MQTT_TOPICS", "#").split(",") if t.strip()]
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))

# 資料庫種類（mysql 或 sqlite）和要寫入的資料表名稱
DB_TYPE = os.getenv("DB_TYPE", "mysql").lower()
DB_TABLE = os.getenv("DB_TABLE", "mqtt_messages")
# MySQL
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "3306"))
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_NAME = os.getenv("DB_NAME", "mqtt_data")
# SQLite
# 相對路徑是以執行指令時所在的目錄為準
SQLITE_PATH = os.getenv("SQLITE_PATH", "mqtt_data.db")

# 日誌輸出到終端機，格式：時間 [等級] 訊息
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("mqtt_to_db")


# ---------- 解析量測值 ----------
# measurements 的欄位 → payload 裡可接受的鍵名（依序比對，先找到的為準）。
# 電表的訊息格式確定後，把實際的鍵名加在這裡即可。
FIELD_ALIASES = {
    "voltage_v":    ("voltage_v", "voltage", "V"),
    "current_a":    ("current_a", "current", "I"),
    "power_w":      ("power_w", "power", "P"),
    "energy_kwh":   ("energy_kwh", "energy", "E"),  # 必須是累積度數
    "frequency_hz": ("frequency_hz", "frequency", "F"),
    "power_factor": ("power_factor", "pf", "PF"),
}
TIME_KEYS = ("ts", "measured_at", "timestamp", "time")


def to_utc_naive(dt):
    """轉成不帶時區的 UTC 時間，精確到秒（measured_at 的格式）。"""
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt.replace(microsecond=0)


def parse_time(value):
    """解析 payload 的時間：ISO 8601 字串（沒帶時區視為 UTC），或 Unix 秒／毫秒。"""
    if isinstance(value, bool):
        raise ValueError(value)
    if isinstance(value, (int, float)):
        # 大於 1e12 視為毫秒
        seconds = value / 1000 if value > 1e12 else value
        return datetime.fromtimestamp(seconds, timezone.utc)
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.strip())
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise ValueError(value)


def parse_measurement(data, received_utc):
    """
    從 JSON 物件取出量測值，回傳 (measured_at, {欄位: 數值})。
    不是 JSON 物件、或一個量測欄位都沒有時回傳 None。
    """
    if not isinstance(data, dict):
        return None
    values = {}
    for column, keys in FIELD_ALIASES.items():
        for key in keys:
            if key in data:
                try:
                    value = float(data[key])
                    # NaN、無限大存不進資料庫，當成沒有值
                    values[column] = value if math.isfinite(value) else None
                except (TypeError, ValueError):
                    values[column] = None
                break
    if not any(v is not None for v in values.values()):
        return None

    # 量測時間：沒送、格式錯誤、或明顯不合理（裝置沒校時常會送 1970 年）時，
    # 改用收到訊息的時間
    measured_at = received_utc
    raw_time = next((data[k] for k in TIME_KEYS if k in data), None)
    if raw_time is not None:
        try:
            t = to_utc_naive(parse_time(raw_time))
            if datetime(2000, 1, 1) <= t <= received_utc + timedelta(days=1):
                measured_at = t
            else:
                log.warning("量測時間不合理（%s），改用收到的時間", raw_time)
        except (ValueError, OverflowError, OSError):
            log.warning("無法解析量測時間（%s），改用收到的時間", raw_time)
    return measured_at, values


# ---------- 資料庫 ----------
class Database:
    """負責連線資料庫、建立資料表和寫入訊息，同時支援 MySQL 和 SQLite。"""

    # 遇到未知主題時，最多每隔幾秒重新讀一次 devices 表
    DEVICE_RELOAD_INTERVAL = 60

    def __init__(self):
        # 確保同一時間只有一個執行緒使用資料庫連線
        self.lock = threading.Lock()
        self.conn = None
        # 主題 → device_id；None 代表這個資料庫不解析量測值
        self.devices = None
        self.devices_loaded_at = 0
        # 原始訊息表是否有 device_id 欄位（power_monitoring_mqtt 的 mqtt_messages 有）
        self.has_device_column = False
        self.connect()
        self.create_table()
        self.load_devices()

    def connect(self):
        """依照 DB_TYPE 連線資料庫，並設定對應的 SQL 參數佔位符（self.ph）。"""
        if DB_TYPE == "sqlite":
            self.conn = sqlite3.connect(SQLITE_PATH, check_same_thread=False)
            self.ph = "?"  # SQLite 的參數佔位符
        elif DB_TYPE == "mysql":
            # 只有用 MySQL 時才需要 pymysql，所以在這裡才匯入
            import pymysql

            # 資料庫不存在就先建立
            tmp = pymysql.connect(host=DB_HOST, port=DB_PORT, user=DB_USER,
                                  password=DB_PASSWORD, charset="utf8mb4")
            with tmp.cursor() as cur:
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{DB_NAME}` "
                            "DEFAULT CHARACTER SET utf8mb4")
            tmp.close()
            self.conn = pymysql.connect(host=DB_HOST, port=DB_PORT, user=DB_USER,
                                        password=DB_PASSWORD, database=DB_NAME,
                                        charset="utf8mb4", autocommit=False)
            self.ph = "%s"  # MySQL 的參數佔位符
        else:
            raise ValueError(f"不支援的 DB_TYPE：{DB_TYPE}（請用 mysql 或 sqlite）")
        log.info("已連線資料庫（%s）", DB_TYPE)

    def create_table(self):
        """資料表不存在時才建立，已存在的資料表不會被修改。"""
        if DB_TYPE == "sqlite":
            sql = f"""
            CREATE TABLE IF NOT EXISTS {DB_TABLE} (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                topic       TEXT NOT NULL,
                payload     TEXT,
                qos         INTEGER,
                retain      INTEGER,
                is_json     INTEGER,
                received_at TEXT NOT NULL
            )"""
        else:
            sql = f"""
            CREATE TABLE IF NOT EXISTS `{DB_TABLE}` (
                id          BIGINT AUTO_INCREMENT PRIMARY KEY,
                topic       VARCHAR(255) NOT NULL,
                payload     MEDIUMTEXT,
                qos         TINYINT,
                retain      TINYINT(1),
                is_json     TINYINT(1),
                received_at DATETIME(3) NOT NULL,
                INDEX idx_topic (topic),
                INDEX idx_received_at (received_at)
            ) DEFAULT CHARSET=utf8mb4"""
        cur = self.conn.cursor()
        cur.execute(sql)
        self.conn.commit()
        cur.close()

    def load_devices(self):
        """讀取 devices 表的「主題 → device_id」對應；沒有 devices 表就不解析量測值。"""
        self.devices_loaded_at = time.monotonic()
        if DB_TYPE != "mysql":
            return
        cur = self.conn.cursor()
        cur.execute("SHOW TABLES LIKE 'devices'")
        if cur.fetchone() is None:
            cur.close()
            log.info("資料庫沒有 devices 表，只存原始訊息")
            return
        cur.execute(f"SHOW COLUMNS FROM `{DB_TABLE}` LIKE 'device_id'")
        self.has_device_column = cur.fetchone() is not None
        cur.execute("SELECT mqtt_topic, device_id FROM devices WHERE is_active = 1")
        self.devices = dict(cur.fetchall())
        cur.close()
        # 結束 SELECT 開啟的交易，之後才讀得到其他連線新增的裝置
        self.conn.commit()
        log.info("已載入 %d 台裝置的主題對應", len(self.devices))

    def find_device(self, topic):
        """依主題找 device_id；找不到時視情況重新讀取 devices 表。"""
        if self.devices is None:
            return None
        if (topic not in self.devices
                and time.monotonic() - self.devices_loaded_at > self.DEVICE_RELOAD_INTERVAL):
            self.load_devices()
        return self.devices.get(topic)

    def save(self, topic, payload, qos, retain, is_json, received_at, data, received_utc):
        """
        存一則訊息，回傳寫入 measurements 的結果：
        None（不是量測資料）、"inserted"、"duplicate" 或 "unknown_topic"。
        原始訊息和量測值在同一個交易內寫入。
        MySQL 連線中斷時會重連並重試一次，仍失敗就拋出例外。
        """
        with self.lock:
            for attempt in range(2):
                try:
                    return self._save(topic, payload, qos, retain, is_json,
                                      received_at, data, received_utc)
                except Exception as e:
                    try:
                        self.conn.rollback()
                    except Exception:
                        pass
                    # MySQL 連線斷掉時重連一次再試
                    if attempt == 0 and DB_TYPE == "mysql":
                        log.warning("寫入失敗，重新連線資料庫：%s", e)
                        try:
                            # 先嘗試恢復原本的連線，不行再重新建立
                            self.conn.ping(reconnect=True)
                        except Exception:
                            self.connect()
                        continue
                    raise

    def _save(self, topic, payload, qos, retain, is_json, received_at, data, received_utc):
        cur = self.conn.cursor()
        # 資料表名稱來自 .env，只有數值部分使用參數化查詢
        # retain 和 is_json 是布林值，轉成 0 或 1 再存
        cur.execute(
            f"INSERT INTO {DB_TABLE} "
            f"(topic, payload, qos, retain, is_json, received_at) "
            f"VALUES ({', '.join([self.ph] * 6)})",
            (topic, payload, qos, int(retain), int(is_json), received_at))
        message_id = cur.lastrowid

        result = None
        parsed = parse_measurement(data, received_utc) if self.devices is not None else None
        if parsed is not None:
            device_id = self.find_device(topic)
            if device_id is None:
                result = "unknown_topic"
            else:
                measured_at, values = parsed
                columns = ["device_id", "measured_at", "message_id", *values]
                # 同一台裝置、同一秒已經有資料時（例如 QoS 1 重送）略過
                cur.execute(
                    f"INSERT IGNORE INTO measurements ({', '.join(columns)}) "
                    f"VALUES ({', '.join(['%s'] * len(columns))})",
                    (device_id, measured_at, message_id, *values.values()))
                result = "inserted" if cur.rowcount == 1 else "duplicate"
                if self.has_device_column:
                    cur.execute(f"UPDATE {DB_TABLE} SET device_id = %s WHERE id = %s",
                                (device_id, message_id))
        self.conn.commit()
        cur.close()
        return result

    def close(self):
        """關閉資料庫連線。"""
        if self.conn:
            self.conn.close()


# ---------- MQTT ----------
def main():
    """連線資料庫和 MQTT broker，然後持續接收訊息，直到收到結束訊號。"""
    db = Database()
    # 已提醒過「對不到裝置」的主題，避免同一個主題一直重複提醒
    warned_topics = set()

    # 每次連上 broker 時觸發（包含斷線重連）
    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("MQTT 連線失敗：%s", reason_code)
            return
        log.info("已連線 MQTT broker %s:%s", MQTT_HOST, MQTT_PORT)
        # 重連後也會重新訂閱
        for topic in MQTT_TOPICS:
            client.subscribe(topic, qos=MQTT_QOS)
            log.info("已訂閱主題：%s", topic)

    # 與 broker 斷線時觸發，重連由 loop_forever() 處理
    def on_disconnect(client, userdata, flags, reason_code, properties):
        log.warning("MQTT 已斷線（%s），會自動重連", reason_code)

    # 每收到一則訂閱主題的訊息時觸發
    def on_message(client, userdata, msg):
        # mqtt_messages.received_at 存本機時間，精確到毫秒（[:-3] 去掉最後三位微秒）；
        # measurements.measured_at 則一律用 UTC
        now = datetime.now(timezone.utc)
        received_at = now.astimezone().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        received_utc = to_utc_naive(now)
        # msg.payload 是 bytes，先轉成文字
        try:
            payload = msg.payload.decode("utf-8")
        except UnicodeDecodeError:
            payload = msg.payload.hex()  # 二進位資料存成 hex
        # 判斷是否為合法 JSON，存的仍是原始字串
        # 注意：單純的數字（例如 123）也算合法 JSON，但不會被當成量測資料
        try:
            data = json.loads(payload)
            is_json = True
        except ValueError:
            data = None
            is_json = False
        # 寫入失敗只記錄錯誤，不中斷程式，這則訊息不會再重試
        try:
            result = db.save(msg.topic, payload, msg.qos, msg.retain, is_json,
                             received_at, data, received_utc)
        except Exception as e:
            log.error("寫入資料庫失敗 [%s]：%s", msg.topic, e)
            return
        if result == "inserted":
            log.info("已存入量測值 [%s] %s", msg.topic, payload[:200])
        elif result == "duplicate":
            log.info("重複的量測值，已略過 [%s] %s", msg.topic, payload[:200])
        elif result == "unknown_topic":
            if msg.topic not in warned_topics:
                warned_topics.add(msg.topic)
                log.warning("主題 [%s] 對不到 devices.mqtt_topic，只存原始訊息", msg.topic)
        else:
            log.info("已存入 [%s] %s", msg.topic, payload[:200])

    # 建立 MQTT client 並註冊上面的 callback
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=MQTT_CLIENT_ID)
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    # 斷線後的重連間隔：從 1 秒開始逐步拉長，最多 30 秒
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    # 斷開 MQTT 連線後，loop_forever() 就會結束
    def shutdown(*_):
        log.info("收到結束訊號，關閉中…")
        client.disconnect()

    # Ctrl+C（SIGINT）和 kill（SIGTERM）都走同樣的關閉流程
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    # 第一次連線：broker 連不上時每 5 秒重試一次
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except OSError as e:
            log.error("無法連線 MQTT broker：%s，5 秒後重試", e)
            time.sleep(5)

    # 持續接收訊息並觸發 callback，會停在這裡直到主動斷線
    client.loop_forever()
    # 收到結束訊號後才會執行到這裡
    db.close()
    log.info("已結束")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log.exception("程式錯誤：%s", e)
        sys.exit(1)
