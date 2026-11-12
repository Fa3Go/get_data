-- ============================================================
-- power_monitoring_mqtt: based on power_monitoring, adapted to receive MQTT data
--
-- Differences from power_monitoring:
--   1. devices: mapped by mqtt_topic (thingspeak_channel_id kept as optional)
--   2. measurements: entry_id is optional (only old ThingSpeak rows have it),
--      (device_id, measured_at) is unique, since QoS 1 can redeliver a message
--   3. New mqtt_messages: keeps every raw MQTT message for debugging and re-parsing
--   4. New trigger: inserting into measurements updates device_latest
--
-- Time convention: measured_at is always UTC (same as the old data)
--
-- Run: mysql -u <user> -p < sql/schema_mqtt.sql
-- ============================================================

CREATE DATABASE IF NOT EXISTS `power_monitoring_mqtt`
  DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE `power_monitoring_mqtt`;

-- ---------- Spaces (classrooms) ----------
CREATE TABLE IF NOT EXISTS `spaces` (
  `space_id`   int NOT NULL AUTO_INCREMENT,
  `space_name` varchar(50) NOT NULL,
  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`space_id`),
  UNIQUE KEY `uq_spaces_space_name` (`space_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Class schedules ----------
CREATE TABLE IF NOT EXISTS `class_schedules` (
  `schedule_id`     int NOT NULL AUTO_INCREMENT,
  `space_id`        int NOT NULL,
  `semester`        varchar(50) NOT NULL,
  `weekday`         tinyint NOT NULL,
  `start_time`      time NOT NULL,
  `end_time`        time NOT NULL,
  `course_name`     varchar(100) NOT NULL,
  `class_name`      varchar(50) DEFAULT NULL,
  `instructor_name` varchar(50) DEFAULT NULL,
  `is_active`       tinyint(1) DEFAULT '1',
  `created_at`      timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`schedule_id`),
  KEY `idx_schedule_space_weekday_time` (`space_id`,`weekday`,`start_time`,`end_time`),
  CONSTRAINT `fk_schedule_space` FOREIGN KEY (`space_id`) REFERENCES `spaces` (`space_id`)
    ON DELETE RESTRICT ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Devices, mapped by MQTT topic ----------
CREATE TABLE IF NOT EXISTS `devices` (
  `device_id`             int NOT NULL AUTO_INCREMENT,
  `space_id`              int NOT NULL,
  `device_name`           varchar(100) NOT NULL,
  `phase_type`            enum('single','three') NOT NULL,
  `mqtt_topic`            varchar(255) NOT NULL COMMENT 'MQTT topic this device publishes to, e.g. power/H707/single110',
  `thingspeak_channel_id` int DEFAULT NULL COMMENT 'Old ThingSpeak channel, for reference only',
  `is_active`             tinyint(1) NOT NULL DEFAULT '1',
  `created_at`            timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`device_id`),
  UNIQUE KEY `uq_devices_mqtt_topic` (`mqtt_topic`),
  UNIQUE KEY `uq_devices_channel` (`thingspeak_channel_id`),
  KEY `idx_devices_space_id` (`space_id`),
  CONSTRAINT `fk_devices_space` FOREIGN KEY (`space_id`) REFERENCES `spaces` (`space_id`)
    ON DELETE RESTRICT ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Raw MQTT messages ----------
-- Columns match what mqtt_to_db.py writes (DB_TABLE=mqtt_messages),
-- so the script works unchanged; device_id is filled in by a later parser.
CREATE TABLE IF NOT EXISTS `mqtt_messages` (
  `id`          bigint NOT NULL AUTO_INCREMENT,
  `topic`       varchar(255) NOT NULL,
  `payload`     mediumtext,
  `qos`         tinyint DEFAULT NULL,
  `retain`      tinyint(1) DEFAULT NULL,
  `is_json`     tinyint(1) DEFAULT NULL,
  `received_at` datetime(3) NOT NULL,
  `device_id`   int DEFAULT NULL COMMENT 'Matched device, NULL if none',
  PRIMARY KEY (`id`),
  KEY `idx_topic` (`topic`),
  KEY `idx_received_at` (`received_at`),
  KEY `idx_mqtt_messages_device` (`device_id`),
  CONSTRAINT `fk_mqtt_messages_device` FOREIGN KEY (`device_id`) REFERENCES `devices` (`device_id`)
    ON DELETE SET NULL ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Measurements ----------
CREATE TABLE IF NOT EXISTS `measurements` (
  `id`           bigint NOT NULL AUTO_INCREMENT,
  `device_id`    int NOT NULL,
  `entry_id`     int DEFAULT NULL COMMENT 'ThingSpeak entry number, old rows only',
  `measured_at`  datetime NOT NULL COMMENT 'UTC',
  `ingested_at`  datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `voltage_v`    double DEFAULT NULL,
  `current_a`    double DEFAULT NULL,
  `power_w`      double DEFAULT NULL,
  `energy_kwh`   double DEFAULT NULL,
  `frequency_hz` double DEFAULT NULL,
  `power_factor` double DEFAULT NULL,
  `co2e_kg`      double DEFAULT NULL,
  `message_id`   bigint DEFAULT NULL COMMENT 'Source mqtt_messages.id',
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_measurements_device_time` (`device_id`,`measured_at`),
  UNIQUE KEY `uq_measurements_device_entry` (`device_id`,`entry_id`),
  KEY `idx_measurements_message` (`message_id`),
  CONSTRAINT `fk_measurements_device` FOREIGN KEY (`device_id`) REFERENCES `devices` (`device_id`)
    ON DELETE RESTRICT ON UPDATE CASCADE,
  CONSTRAINT `fk_measurements_message` FOREIGN KEY (`message_id`) REFERENCES `mqtt_messages` (`id`)
    ON DELETE SET NULL ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Latest reading per device ----------
CREATE TABLE IF NOT EXISTS `device_latest` (
  `device_id`    int NOT NULL,
  `measured_at`  datetime NOT NULL COMMENT 'UTC',
  `voltage_v`    double DEFAULT NULL,
  `current_a`    double DEFAULT NULL,
  `power_w`      double DEFAULT NULL,
  `energy_kwh`   double DEFAULT NULL,
  `frequency_hz` double DEFAULT NULL,
  `power_factor` double DEFAULT NULL,
  `co2e_kg`      double DEFAULT NULL,
  `updated_at`   datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`device_id`),
  CONSTRAINT `fk_latest_device` FOREIGN KEY (`device_id`) REFERENCES `devices` (`device_id`)
    ON DELETE RESTRICT ON UPDATE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- ---------- Update device_latest on insert into measurements ----------
-- Only a newer reading overwrites it, so backfilling old rows keeps the latest value.
-- measured_at is updated last so the IF() checks above compare against the old value.
DROP TRIGGER IF EXISTS `trg_measurements_latest`;
DELIMITER $$
CREATE TRIGGER `trg_measurements_latest`
AFTER INSERT ON `measurements`
FOR EACH ROW
BEGIN
  INSERT INTO `device_latest`
    (`device_id`, `measured_at`, `voltage_v`, `current_a`, `power_w`,
     `energy_kwh`, `frequency_hz`, `power_factor`, `co2e_kg`)
  VALUES
    (NEW.device_id, NEW.measured_at, NEW.voltage_v, NEW.current_a, NEW.power_w,
     NEW.energy_kwh, NEW.frequency_hz, NEW.power_factor, NEW.co2e_kg)
  ON DUPLICATE KEY UPDATE
    `voltage_v`    = IF(NEW.measured_at >= `measured_at`, NEW.voltage_v,    `voltage_v`),
    `current_a`    = IF(NEW.measured_at >= `measured_at`, NEW.current_a,    `current_a`),
    `power_w`      = IF(NEW.measured_at >= `measured_at`, NEW.power_w,      `power_w`),
    `energy_kwh`   = IF(NEW.measured_at >= `measured_at`, NEW.energy_kwh,   `energy_kwh`),
    `frequency_hz` = IF(NEW.measured_at >= `measured_at`, NEW.frequency_hz, `frequency_hz`),
    `power_factor` = IF(NEW.measured_at >= `measured_at`, NEW.power_factor, `power_factor`),
    `co2e_kg`      = IF(NEW.measured_at >= `measured_at`, NEW.co2e_kg,      `co2e_kg`),
    `measured_at`  = GREATEST(`measured_at`, NEW.measured_at);
END$$
DELIMITER ;
