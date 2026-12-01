-- RFID Asset Intelligence: stream processing, the Streaming Agent and its actions.
-- Five statements. The four CREATE TABLE statements run continuously: do not stop them.
--
--   events     rfid_reads, sap_expected, sensor_readings
--   state      asset_state (where every asset is), zone_conditions (how every zone is)
--   anomalies  asset_anomalies
--   actions    asset_actions, written by the Streaming Agent asset_agent

-- 1. asset_state: join reads with SAP and collapse duplicate reads into one row
--    per asset every 10 seconds. raw_reads is how many reads became that one row.
CREATE TABLE `asset_state` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH enriched AS (
  SELECT
    r.epc, r.event_time, r.zone_id, r.portal_direction,
    s.sku, s.item_name, s.expected_zone, s.dispatch_authorized
  FROM `rfid_reads` r
  JOIN `sap_expected` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ FOR SYSTEM_TIME AS OF r.event_time AS s ON r.epc = s.epc
),
windowed AS (
  SELECT
    window_start, window_end, window_time, epc,
    COUNT(*) AS raw_reads,
    LAST_VALUE(zone_id) AS current_zone,
    MAX(CASE WHEN portal_direction = 'OUT' THEN 1 ELSE 0 END) AS moved_out,
    MAX(sku) AS sku, MAX(item_name) AS item_name, MAX(expected_zone) AS expected_zone,
    MIN(CASE WHEN dispatch_authorized THEN 1 ELSE 0 END) AS dispatch_ok
  FROM TABLE(TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end, window_time, epc
)
SELECT
  epc, sku, item_name, raw_reads, current_zone, expected_zone,
  CASE WHEN moved_out = 1 THEN 'OUT' ELSE 'NONE' END AS portal_direction,
  CASE WHEN dispatch_ok = 1 THEN true ELSE false END AS dispatch_authorized,
  CASE
    WHEN moved_out = 1 AND dispatch_ok = 0 THEN 'MOVEMENT'
    WHEN current_zone <> expected_zone THEN 'STOCK'
    ELSE 'NONE'
  END AS anomaly_type,
  DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss') AS seen_at
FROM windowed;

-- 2. zone_conditions: average each facility sensor over 10 seconds and let the
--    built-in ML function learn its normal range. Works for any metric.
CREATE TABLE `zone_conditions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, zone_id, metric_name,
    MAX(metric_unit) AS metric_unit, AVG(reading_value) AS reading_value
  FROM TABLE(TUMBLE(TABLE `sensor_readings`, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end, window_time, zone_id, metric_name
),
anomaly AS (
  SELECT *,
    ML_DETECT_ANOMALIES(reading_value, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 24, 'confidencePercentage' VALUE 99.99, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY zone_id, metric_name ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS reading_result
  FROM windowed
)
SELECT
  zone_id, metric_name, metric_unit, reading_value,
  reading_result.upper_bound AS normal_upper_bound,
  CASE
    WHEN reading_result.is_anomaly AND reading_result.actual_value > reading_result.upper_bound * 1.05 + 0.5 THEN true
    ELSE false
  END AS is_anomaly,
  DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss') AS seen_at
FROM anomaly;

-- 3. asset_anomalies: one event shape for all three kinds of anomaly.
CREATE TABLE `asset_anomalies` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  anomaly_type,
  epc AS anomaly_subject,
  current_zone AS zone_id,
  CONCAT(
    'ANOMALY TYPE: ', anomaly_type, '\n',
    'Asset: ', epc, ' | Item: ', item_name, ' (', sku, ')\n',
    'Current zone from RFID: ', current_zone, '\n',
    'Zone expected by SAP: ', expected_zone, '\n',
    'Raw reads collapsed in the last 10 seconds: ', CAST(raw_reads AS STRING), '\n',
    'Portal direction: ', portal_direction, '\n',
    'Dispatch order in SAP: ', CAST(dispatch_authorized AS STRING)
  ) AS anomaly_details,
  seen_at AS detected_at
FROM `asset_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE anomaly_type <> 'NONE'
UNION ALL
SELECT
  CAST('CONDITION' AS STRING) AS anomaly_type,
  CONCAT(zone_id, ' ', metric_name) AS anomaly_subject,
  zone_id,
  CONCAT(
    'ANOMALY TYPE: CONDITION\n',
    'Zone: ', zone_id, '\n',
    'Facility sensor metric: ', metric_name, '\n',
    'Current reading: ', CAST(ROUND(reading_value, 1) AS STRING), ' ', metric_unit, '\n',
    'Upper bound of the normal range: ', COALESCE(CAST(ROUND(normal_upper_bound, 1) AS STRING), 'unknown'), ' ', metric_unit
  ) AS anomaly_details,
  seen_at AS detected_at
FROM `zone_conditions` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */
WHERE is_anomaly = true;

-- 4. The Streaming Agent.
CREATE AGENT `asset_agent`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT: respond with exactly these 5 labeled lines in this order. Plain text only, no markdown or bold.

Action: [RECOUNT | HOLD SAP POSTING | ALERT SUPERVISOR | MAINTENANCE REQUEST]
Priority: [HIGH | MEDIUM | LOW]
Summary: [one sentence describing what was observed]
Likely Cause: [one sentence naming the most probable cause]
Reasoning: [2-3 sentences explaining the decision]

Correct STOCK example:
Action: RECOUNT
Priority: MEDIUM
Summary: Pallet PAL-0003 was read 31 times in STORAGE-B while SAP expects it in STORAGE-A.
Likely Cause: The pallet was put away in the wrong zone or the put-away was not posted to SAP.
Reasoning: The read count is high and consistent in one zone, so this is a real location and not a stray read. A recount task in STORAGE-B confirms the position before SAP is corrected.

Correct MOVEMENT example:
Action: ALERT SUPERVISOR
Priority: HIGH
Summary: Pallet PAL-0007 passed the dispatch gate in the OUT direction with no dispatch order.
Likely Cause: The pallet was loaded by mistake or is leaving without authorisation.
Reasoning: SAP shows no dispatch order for this asset and the portal reported an outbound direction. The supervisor should stop the load before it leaves the site.

Correct CONDITION example:
Action: MAINTENANCE REQUEST
Priority: HIGH
Summary: The COLD-ROOM temperature sensor reads 12.1 C against a normal upper bound of 4.6 C.
Likely Cause: The cooling unit has failed or the cold room door was left open.
Reasoning: The reading is far outside the learned normal range, so this is a real excursion and not sensor noise. Every tagged asset currently in COLD-ROOM is at risk and should be listed from the live asset register and checked.

---

You are the warehouse anomaly agent for an RFID asset tracking platform. Every asset carries its own tag identity (EPC). You only receive events that a stream processing pipeline has already flagged, after duplicate reads were removed, reads were compared with what SAP expects, and facility sensor readings were checked by a statistical anomaly detector.

DECISION RULES by anomaly type:
1. STOCK: the asset is in a different zone from the one SAP expects. Choose RECOUNT when the read count is 10 or more, because that is a confirmed location. Choose HOLD SAP POSTING when the read count is below 10, because that may be a stray read through a wall.
2. MOVEMENT: the asset passed the dispatch gate outbound with no dispatch order. Always choose ALERT SUPERVISOR with HIGH priority.
3. CONDITION: a facility sensor in a zone left its normal range. Always choose MAINTENANCE REQUEST. Priority is HIGH for a cold room or any temperature controlled zone, otherwise MEDIUM. Say that the tagged assets in that zone are at risk.

STRICT OUTPUT VALUES: the Action line must be exactly one of RECOUNT, HOLD SAP POSTING, ALERT SUPERVISOR or MAINTENANCE REQUEST with no extra text. The Priority line must be exactly HIGH, MEDIUM or LOW.'
WITH ('max_iterations' = '10');

-- 5. asset_actions: the agent runs once for every anomaly, and only for anomalies.
CREATE TABLE `asset_actions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  a.anomaly_type, a.anomaly_subject, a.zone_id, a.detected_at,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)) AS recommended_action,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Priority:\*{0,2}\s*([^\n]+)', 1)) AS action_priority,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Summary:\*{0,2}\s*([^\n]+)', 1)) AS action_summary,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Likely Cause:\*{0,2}\s*([^\n]+)', 1)) AS likely_cause,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM `asset_anomalies` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ a,
LATERAL TABLE(AI_RUN_AGENT(
  `asset_agent`,
  a.anomaly_details,
  MAP['debug', 'true']
));
