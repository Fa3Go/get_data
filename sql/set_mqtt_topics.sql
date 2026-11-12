-- Set each device's MQTT topic. mqtt_to_db.py looks up devices.mqtt_topic by the
-- incoming topic to find the device_id. Once the meters' real topics are decided,
-- change the values below and run this again.
--
-- Run: mysql -u <user> -p < sql/set_mqtt_topics.sql

USE `power_monitoring_mqtt`;

UPDATE `devices` SET `mqtt_topic` = 'power/H707/single110' WHERE `device_id` = 1;
UPDATE `devices` SET `mqtt_topic` = 'power/H707/single220' WHERE `device_id` = 2;
UPDATE `devices` SET `mqtt_topic` = 'power/H707/three220'  WHERE `device_id` = 3;

SELECT `device_id`, `device_name`, `mqtt_topic`, `is_active` FROM `devices`;
