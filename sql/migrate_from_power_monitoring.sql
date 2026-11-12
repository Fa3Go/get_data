-- ============================================================
-- (Optional) Copy the existing data from Eletric into power_monitoring_mqtt
--
-- Prerequisites:
--   1. The existing data is in the Eletric database
--   2. sql/schema_mqtt.sql has been run
-- Eletric is only read, never modified. Safe to re-run: no duplicate rows.
--
-- Run: mysql -u <user> -p < sql/migrate_from_power_monitoring.sql
-- ============================================================

USE `power_monitoring_mqtt`;

INSERT IGNORE INTO `spaces` (`space_id`, `space_name`, `created_at`)
SELECT `space_id`, `space_name`, `created_at`
FROM `Eletric`.`spaces`;

INSERT IGNORE INTO `class_schedules`
  (`schedule_id`, `space_id`, `semester`, `weekday`, `start_time`, `end_time`,
   `course_name`, `class_name`, `instructor_name`, `is_active`, `created_at`)
SELECT `schedule_id`, `space_id`, `semester`, `weekday`, `start_time`, `end_time`,
       `course_name`, `class_name`, `instructor_name`, `is_active`, `created_at`
FROM `Eletric`.`class_schedules`;

-- mqtt_topic starts as a placeholder: power/<space>/<device name>.
-- Once the real MQTT topics are known, correct them with the UPDATE at the bottom.
INSERT IGNORE INTO `devices`
  (`device_id`, `space_id`, `device_name`, `phase_type`, `mqtt_topic`,
   `thingspeak_channel_id`, `created_at`)
SELECT d.`device_id`, d.`space_id`, d.`device_name`, d.`phase_type`,
       CONCAT('power/', s.`space_name`, '/', d.`device_name`),
       d.`thingspeak_channel_id`, d.`created_at`
FROM `Eletric`.`devices` d
JOIN `Eletric`.`spaces` s ON s.`space_id` = d.`space_id`;

-- About 480k rows, takes a moment; the trigger also fills device_latest.
-- If a device has duplicate rows at the same time, only the first is kept.
INSERT IGNORE INTO `measurements`
  (`device_id`, `entry_id`, `measured_at`, `ingested_at`, `voltage_v`, `current_a`,
   `power_w`, `energy_kwh`, `frequency_hz`, `power_factor`, `co2e_kg`)
SELECT `device_id`, `entry_id`, `measured_at`, `ingested_at`, `voltage_v`, `current_a`,
       `power_w`, `energy_kwh`, `frequency_hz`, `power_factor`, `co2e_kg`
FROM `Eletric`.`measurements`
ORDER BY `id`;

-- Check the result
SELECT 'spaces' AS tbl, COUNT(*) AS n FROM `spaces`
UNION ALL SELECT 'devices', COUNT(*) FROM `devices`
UNION ALL SELECT 'class_schedules', COUNT(*) FROM `class_schedules`
UNION ALL SELECT 'measurements', COUNT(*) FROM `measurements`
UNION ALL SELECT 'device_latest', COUNT(*) FROM `device_latest`;

SELECT `device_id`, `device_name`, `mqtt_topic` FROM `devices`;

-- Once the real topics are known, set them, for example:
-- UPDATE `devices` SET `mqtt_topic` = 'power/H707/single110' WHERE `device_id` = 1;
