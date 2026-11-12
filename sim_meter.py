"""
模擬電表：定時把假的量測資料發布到 MQTT，用來在真的電表改好之前測試整條流程。

注意：預設會發布到 .env 指定的 broker。正式的 mqtt_to_db.py 如果也連著同一個
broker，假資料就會進到正式資料庫、出現在儀表板上。測試時請另開一個 broker
（例如 mosquitto -p 18830），並讓測試用的 mqtt_to_db.py 寫進另一個資料庫：
  MQTT_PORT=18830 DB_NAME=power_monitoring_mqtt_test .venv/bin/python mqtt_to_db.py
  .venv/bin/python sim_meter.py --port 18830 --interval 5 --count 10
測試資料庫要先用 sql/schema_mqtt.sql 建立（把資料庫名稱換掉），並在 devices 填入主題。
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

# 主題名稱 → (額定電壓, 平均功率 W)
METERS = {
    "single110": (110.0, 80.0),
    "single220": (220.0, 300.0),
    "three220":  (220.0, 1500.0),
}


def main():
    p = argparse.ArgumentParser(description="模擬電表，發布假的量測資料到 MQTT")
    p.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    p.add_argument("--username", default=os.getenv("MQTT_USERNAME") or None)
    p.add_argument("--password", default=os.getenv("MQTT_PASSWORD") or None)
    p.add_argument("--prefix", default="power/H707", help="主題前綴，主題為 <prefix>/<電表>")
    p.add_argument("--meters", default=",".join(METERS), help="要模擬的電表，逗號分隔")
    p.add_argument("--interval", type=float, default=60, help="每幾秒送一次")
    p.add_argument("--count", type=int, default=0, help="送幾輪後結束，0 代表不停")
    p.add_argument("--start-kwh", type=float, default=100.0, help="累積度數的起始值")
    args = p.parse_args()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"sim_meter_{os.getpid()}")
    if args.username:
        client.username_pw_set(args.username, args.password)
    client.connect(args.host, args.port, keepalive=60)
    client.loop_start()

    meters = [m.strip() for m in args.meters.split(",") if m.strip()]
    energy = {m: args.start_kwh for m in meters}
    last = time.monotonic()
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            now = time.monotonic()
            hours = (now - last) / 3600
            last = now
            for m in meters:
                volt, watt = METERS[m]
                power = max(0.0, random.gauss(watt, watt * 0.1))
                # 累積度數只會增加
                energy[m] += power * hours / 1000
                payload = {
                    "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "voltage_v": round(random.gauss(volt, 1.5), 1),
                    "current_a": round(power / volt / 0.9, 2),
                    "power_w": round(power, 1),
                    "energy_kwh": round(energy[m], 4),
                    "frequency_hz": round(random.gauss(60, 0.05), 2),
                    "power_factor": round(random.uniform(0.85, 0.99), 2),
                }
                topic = f"{args.prefix}/{m}"
                client.publish(topic, json.dumps(payload), qos=1).wait_for_publish()
                print(topic, json.dumps(payload), flush=True)
            sent += 1
            if args.count == 0 or sent < args.count:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
