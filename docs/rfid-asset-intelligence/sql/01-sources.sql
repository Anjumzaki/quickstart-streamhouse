-- RFID Asset Intelligence: source tables.
-- Run these three statements first, then start the generator:
--   uv run python -m scripts.rfid_gen

-- Raw tag reads from handhelds and portals. The same tag is reported many times.
CREATE TABLE IF NOT EXISTS `rfid_reads` (
  `epc` STRING COMMENT 'Unique tag identity of one asset',
  `reader_id` STRING COMMENT 'Handheld or portal that read the tag',
  `zone_id` STRING COMMENT 'Zone where the reader is',
  `portal_direction` STRING COMMENT 'Direction reported by a portal: IN, OUT or NONE',
  `rssi` DOUBLE COMMENT 'Signal strength of the read',
  `event_time` TIMESTAMP(3) COMMENT 'Read timestamp',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

-- What SAP expects for each asset: the versioned side of the temporal join.
CREATE TABLE IF NOT EXISTS `sap_expected` (
  `epc` STRING COMMENT 'Unique tag identity of one asset',
  `sku` STRING COMMENT 'Item number in SAP',
  `item_name` STRING COMMENT 'Item description',
  `expected_zone` STRING COMMENT 'Zone where SAP says the asset is',
  `dispatch_authorized` BOOLEAN COMMENT 'True when a dispatch order exists for this asset',
  `event_time` TIMESTAMP(3) COMMENT 'SAP update timestamp',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '0.001' SECOND,
  PRIMARY KEY (`epc`) NOT ENFORCED
) DISTRIBUTED BY (`epc`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

-- Facility sensors, one row per sensor reading. Any metric works: temperature,
-- humidity, vibration, CO2. Which ones exist depends on the facility.
CREATE TABLE IF NOT EXISTS `sensor_readings` (
  `sensor_id` STRING COMMENT 'Facility sensor identifier',
  `zone_id` STRING COMMENT 'Zone the sensor monitors',
  `metric_name` STRING COMMENT 'What the sensor measures, for example temperature or humidity',
  `metric_unit` STRING COMMENT 'Unit of the reading',
  `reading_value` DOUBLE COMMENT 'Measured value',
  `event_time` TIMESTAMP(3) COMMENT 'Reading timestamp',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
