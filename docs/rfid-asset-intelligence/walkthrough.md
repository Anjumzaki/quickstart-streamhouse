# RFID Asset Intelligence Agent walkthrough

**Hackathon entry for Confluent AI Day: Streamhouse Edition.** A Confluent Intelligence application that uses **Streaming Agents** and **Lightning Tables** together to watch every RFID-tagged asset in a warehouse, in real time, and act only when something is wrong.

```mermaid
flowchart LR
  R[rfid_reads<br/>handhelds and portals] --> F
  S[sap_expected<br/>what SAP expects] --> F
  E[sensor_readings<br/>facility sensors] --> M
  F[Flink SQL<br/>temporal join + 10s windows] --> AS[asset_state]
  M[Flink SQL<br/>ML_DETECT_ANOMALIES] --> ZC[zone_conditions]
  AS --> AN[asset_anomalies]
  ZC --> AN
  AN --> AG[Streaming Agent<br/>asset_agent]
  AG --> AC[asset_actions]
  AS -. Lightning Table .-> Q[Apps and agents<br/>Lightning Queries, RTCE over MCP]
  ZC -. Lightning Table .-> Q
  AC -. Lightning Table .-> Q
```

In this ~20-minute lab, a simulated warehouse streams RFID tag reads, SAP expectations and facility sensor readings. Flink collapses the duplicate reads, joins them with SAP and uses `ML_DETECT_ANOMALIES` on the sensors. A streaming agent running on Confluent-hosted Claude then decides what to do about each anomaly: `RECOUNT`, `HOLD SAP POSTING`, `ALERT SUPERVISOR` or `MAINTENANCE REQUEST`. Lightning Tables turn the result into a live asset register that any app or agent can query.

It answers three questions about every tagged asset:

| Question | Answered from | Anomaly type |
|---|---|---|
| Is it there? | RFID reads compared with what SAP expects | `STOCK` |
| Is it going where it should? | Portal direction checked against dispatch orders | `MOVEMENT` |
| Are conditions right? | Facility sensors checked against their learned normal range | `CONDITION` |

The agent only runs when the answer to one of them is no.

All data in this lab is synthetic. There is no customer data in this repository.

## The business problem

**Most systems count quantities. RFID tracks identities.** An ERP or warehouse system counts by item number: 40 units of one item is a single record with quantity 40, and a count updates one record. RFID gives every unit its own identity, location and history, so the same count updates 40 records.

**Reads arrive in bursts.** A reader works at machine speed and reports the same tag many times. Devices batch reads into chunks before pushing them, and stock counts happen at the same hour across a site. As an illustration, 1,000 devices at 200 reads per second is 200,000 events per second. A request-and-response backend cannot absorb that: you cannot run one replica per device, and a slow database write stalls the scanner.

**Each blind spot is a direct business loss.** Today these surface in the next count or report, hours or days later:

| Blind spot | Business cost |
|---|---|
| Stock you can't trust | SAP says the item is in one bin and it is in another. Orders stall, counts are repeated and audits fail. |
| Assets that walk out | A tagged asset leaves through the gate with no dispatch order, and nobody knows until the next count. |
| Spoiled goods | A cold room drifts out of range. Without knowing which pallets were inside, the whole room is at risk of being written off. |

The data to catch all three already exists in the reads and the sensors. What is missing is a system that can process it at the speed it arrives and act on it straight away.

## The solution

Make the stream the system of record, and put one agent on top.

| Confluent piece | Its job here |
|---|---|
| Kafka topics | RFID reads, SAP expectations and facility sensor readings arrive as events. |
| Flink SQL | Collapses duplicate reads into one row per asset every 10 seconds, and joins them with what SAP expects. |
| Built-in ML function | `ML_DETECT_ANOMALIES` learns each sensor's normal range and flags readings that leave it. |
| **Streaming Agent** | `asset_agent` receives each anomaly, reasons over it with an LLM and writes an action, a priority, a likely cause and its reasoning. |
| **Lightning Tables** | Turn clean asset state and agent actions into a live asset register, queried in milliseconds with no extra database. |
| Real-Time Context Engine | Serves those tables over MCP, so coding agents and other applications can ask where an asset is and why it was flagged. |

Three things here are specific to streaming and would not come from a plain queue: deduplication over a time window, a join against the version of SAP that was true at the moment of the read, and a replayable log for audit.

The facility sensors are deliberately generic. A sensor row is a zone, a metric name, a unit and a value, so temperature, humidity, vibration or anything else a site has goes through the same pipeline. The link between a sensor and the assets is the zone: the sensor says a room is out of range, and RFID says exactly which assets are in that room.

## How this builds on the F1 Agentic Pit Decisions lab

This entry was built in one afternoon, during AI Day, by reusing the [F1 Agentic Pit Decisions lab](../agentic-pit-decisions/walkthrough.md) in this repository. Every statement follows a pattern from that lab, which is what made it possible in the time available.

| F1 lab | This entry | What stayed the same |
|---|---|---|
| `car_telemetry` | `rfid_reads` | An append-only stream of raw device events |
| `race_standings` | `sap_expected` | An upsert table, used as the versioned side of a temporal join |
| | `sensor_readings` | New: facility sensors, one row per reading |
| `car_state` | `asset_state` and `zone_conditions` | Temporal join, tumbling windows and `ML_DETECT_ANOMALIES` |
| | `asset_anomalies` | New: one event shape for all three anomaly types |
| `pit_strategy_agent` | `asset_agent` | `CREATE AGENT` on the same hosted model, with a labeled-line output format |
| `pit_decisions` | `asset_actions` | `AI_RUN_AGENT` with the answer split into columns |
| `uv run f1-race` | `uv run python -m scripts.rfid_gen` | An Avro producer that reads the same credential card |

Reused without any change:

* The Confluent Cloud environment, cluster and Flink compute pool that `uv run deploy` creates.
* The Confluent-hosted Claude model `llm_textgen_model`, so there are no model keys to manage.
* The credential card at `tmp/agentic-pit-decisions-card.env`.
* The `uv run f1-sql` shell and `uv run setup-rtce`.

What is different from the F1 lab:

* **The agent runs only on anomalies.** The pit agent runs on every lap. Here the agent reads `asset_anomalies`, so a warehouse with thousands of normal reads costs no model calls at all.
* **Two inputs feed one agent.** RFID state and facility sensors are separate pipelines that meet in one anomaly topic.
* **The Lightning Table is the product.** "Where is this item right now?" is the oldest question in RFID, and here the answer comes from the stream itself.

## Set up Confluent Cloud

Skip to [Section 1](#1-create-the-source-tables) if you have already deployed the F1 Agentic Pit Decisions lab.

1. Create a [Confluent Cloud account](https://cnfl.io/learnwithcflt). When the onboarding wizard offers to create a cluster, exit it: deploy creates one for you.
2. Add a payment method under **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts**. Deploy needs one to create the cluster. Free credit is used first.

## Prerequisites

<details>
<summary>for Mac</summary>

```bash
brew install git uv
brew tap hashicorp/tap
brew install hashicorp/tap/terraform
brew install --cask confluent-cli
```

</details>

<details>
<summary>for Windows</summary>

```powershell
winget install --id Git.Git -e --scope user --source winget
winget install --id astral-sh.uv -e --source winget
winget install --id Hashicorp.Terraform -e --source winget
winget install --id ConfluentInc.Confluent-CLI -e --source winget
```

Close PowerShell and open a new window afterwards.

</details>

Check that each tool prints a version:

```bash
git --version
uv --version
terraform -version
confluent version
```

## Deploy to Confluent Cloud

1. Clone this fork and go into it:

    ```bash
    git clone https://github.com/Anjumzaki/quickstart-streamhouse.git
    cd quickstart-streamhouse
    ```

2. **Only if you signed up to Confluent Cloud with SSO:** sign in to the Confluent CLI first.

    ```bash
    confluent login
    ```

3. Deploy your environment:

    ```bash
    uv run deploy
    ```

    | Prompt | Answer |
    |---|---|
    | `Which lab do you want to deploy?` | Enter `2` for **Agentic Pit Decisions**. This entry runs on that lab's environment. |
    | `Email (Enter to skip)` and `Password` | Your Confluent Cloud email and password. Only asked if you aren't signed in. |
    | `Deploy into an existing environment?` | Press **Enter** for a new environment. |
    | `Ready to deploy … ? (y/n)` | Enter `y`. |

> [!NOTE]
>
> Deploy takes about 10 minutes. You do not need to run the F1 lab itself. If `uv run f1-race` is running, stop it so the racing agent is not using the model.

## 1. Create the source tables

Three tables hold the raw events. You can run all three at once:

```bash
uv run f1-sql --file docs/rfid-asset-intelligence/sql/01-sources.sql
```

Or open a **SQL workspace** in the [Flink UI](https://confluent.cloud/go/flink), set **Catalog** to your environment and **Database** to your cluster, and run each statement in its own cell.

1. `rfid_reads`: raw tag reads from handhelds and portals. The same tag is reported many times.

    ```sql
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
    ```

2. `sap_expected`: what SAP expects for each asset. It is an upsert table keyed by `epc`, the versioned side of the temporal join.

    ```sql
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
    ```

3. `sensor_readings`: facility sensors, one row per reading. Any metric works.

    ```sql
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
    ```

## 2. Start the warehouse simulator

In your terminal, in the `quickstart-streamhouse` folder:

```bash
uv run python -m scripts.rfid_gen
```

> [!WARNING]
>
> **Leave it running for the rest of the lab.**

It simulates 10 tagged pallets and 8 facility sensors across four zones, and prints each phase as it happens. Useful options:

| Option | What it does |
|---|---|
| `--extra 200` | Adds 200 background assets, for more read volume |
| `--seed 7` | Makes the noise reproducible |
| `--start-at 140` | Starts the cycle at that second, to reach the stock and movement anomalies sooner |
| `--dry-run` | Prints the scenario without connecting to Kafka |

The scenario repeats every 6 minutes:

| Time in cycle | What happens | Expected result |
|---|---|---|
| 0:00 – 2:30 | Everything is normal | The anomaly detector trains |
| 2:30 | `PAL-0003` is read in STORAGE-B, SAP expects STORAGE-A | `STOCK` → `RECOUNT` |
| 3:10 | `PAL-0007` leaves through the dispatch gate with no dispatch order | `MOVEMENT` → `ALERT SUPERVISOR` |
| 3:10 | `PAL-0009` leaves through the same gate with a dispatch order | Nothing: the agent is not called |
| 3:50 | The COLD-ROOM temperature sensor rises from about 4 C to about 12 C | `CONDITION` → `MAINTENANCE REQUEST` |
| 4:50 | The STORAGE-A humidity sensor rises from about 45% to about 75% | `CONDITION` → `MAINTENANCE REQUEST` |

## 3. Turn raw events into clean state

You can run this section and the next two at once:

```bash
uv run f1-sql --file docs/rfid-asset-intelligence/sql/02-pipeline.sql
```

Or run each statement in its own cell of the SQL workspace, in this order.

1. Create `asset_state`. It joins each read with the SAP version that was true at that moment, then collapses every asset's reads into one row per 10-second window. `raw_reads` is how many reads became that one row. It also decides whether the asset shows a `STOCK` or `MOVEMENT` anomaly.

    ```sql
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
    ```

2. Create `zone_conditions`. It averages each facility sensor over 10 seconds and lets `ML_DETECT_ANOMALIES` learn that sensor's normal range. Nothing in it is specific to temperature or humidity.

    ```sql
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
    ```

> [!NOTE]
>
> These statements run continuously. Don't stop or delete them.

3. Verify the stream in a new cell. A row per asset appears every 10 seconds:

    ```sql
    SELECT epc, raw_reads, current_zone, expected_zone, anomaly_type, seen_at FROM `asset_state`;
    ```

> [!NOTE]
>
> When you're done with a `SELECT`, click **Stop** in its cell to free up your compute pool.

## 4. Bring the anomalies together

1. Create `asset_anomalies`. Stock, movement and condition anomalies arrive from two different pipelines and leave in one event shape, with a plain-text description the agent can read.

    ```sql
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
    ```

## 5. Create the agent and its actions

1. Create `asset_agent`:

    ```sql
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
    ```

2. Create `asset_actions`. It runs `asset_agent` on every row of `asset_anomalies` with `AI_RUN_AGENT` and splits each answer into columns.

    ```sql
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
    ```

> [!NOTE]
>
> This statement runs continuously. Don't stop or delete it.

## 6. Review the results

1. Query `asset_actions` in your SQL workspace:

    ```sql
    SELECT detected_at, anomaly_type, anomaly_subject, recommended_action, action_priority, action_summary
    FROM `asset_actions`;
    ```

    These rows are from the run recorded for this entry:

    | anomaly_type | anomaly_subject | recommended_action | action_priority | action_summary |
    |---|---|---|---|---|
    | `STOCK` | PAL-0003 | `RECOUNT` | MEDIUM | Pallet PAL-0003 carrying Control valve (SKU-1002) was read 32 times in STORAGE-B while SAP expects it in STORAGE-A. |
    | `MOVEMENT` | PAL-0007 | `ALERT SUPERVISOR` | HIGH | Pallet PAL-0007 carrying a servo motor (SKU-3002) passed the dispatch gate in the OUT direction with no dispatch order in SAP. |
    | `CONDITION` | COLD-ROOM temperature | `MAINTENANCE REQUEST` | HIGH | The COLD-ROOM temperature sensor reads 8.8 C against a normal upper bound of 4.2 C. |

    No rows yet? The first anomaly appears 2 minutes 30 seconds into the cycle. The condition anomalies need 12 windows (2 minutes) of normal readings first.

2. Read the agent's full reasoning for one type:

    ```sql
    SELECT anomaly_subject, recommended_action, likely_cause, reasoning
    FROM `asset_actions`
    WHERE anomaly_type = 'CONDITION';
    ```

3. See the contrast that matters. Thousands of raw reads go in, a handful of decisions come out:

    ```sql
    SELECT COUNT(*) AS raw_reads FROM `rfid_reads`;
    ```

    ```sql
    SELECT COUNT(*) AS agent_decisions FROM `asset_actions`;
    ```

> [!NOTE]
>
> An anomaly that lasts 30 seconds spans three or four 10-second windows, so the agent answers once for each of them.

## 7. Enable Lightning Tables

Lightning Tables let apps query a topic's live data, and power the Real-Time Context Engine (RTCE), which lets any AI agent query it over MCP.

Open **[Topics](https://confluent.cloud/go/topics)** and select your **environment** and **cluster**. For `asset_state`, `zone_conditions` and `asset_actions`, click **+ Enable** in the **Lightning Tables** column, then **Enable**, and wait until it says **Lightning Table is enabled**.

Flink output reaches a Lightning Table about once a minute.

## 🧩 Challenge #1: Query the live asset register

Run a Lightning Query against the asset register:

```bash
uv run setup-rtce --lightning asset_state --run
```

In the run recorded for this entry, it returned the live state of all 10 assets in 1,151 ms, round trip from a laptop. One of the rows shows the silent case working: `PAL-0009` at the dispatch gate, outbound, with a dispatch order and no anomaly.

```json
{"epc": "PAL-0009", "sku": "SKU-4001", "item_name": "Gearbox", "raw_reads": "30", "current_zone": "DISPATCH-GATE", "expected_zone": "DISPATCH-GATE", "portal_direction": "OUT", "dispatch_authorized": "TRUE", "anomaly_type": "NONE", "seen_at": "2026-12-01 10:48:50"}
{"epc": "PAL-0007", "sku": "SKU-3002", "item_name": "Servo motor", "raw_reads": "31", "current_zone": "DISPATCH-GATE", "expected_zone": "STORAGE-B", "portal_direction": "OUT", "dispatch_authorized": "FALSE", "anomaly_type": "MOVEMENT", "seen_at": "2026-12-01 10:48:50"}
```

To write your own query, print the command without `--run`, then edit its `query`:

```bash
uv run setup-rtce --lightning asset_state
```

Lightning returns at most 200 rows and rejects `COUNT` and `GROUP BY`.

**Your challenge:** the cold room has just raised a temperature anomaly. Find out which tagged assets are in it.

<details>
<summary>Hint</summary>

```sql
SELECT epc, item_name, seen_at FROM `asset_state` WHERE current_zone = '<zone>' ORDER BY seen_at DESC LIMIT 20
```

</details>

Two more queries worth trying:

```sql
SELECT epc, item_name, current_zone, expected_zone, seen_at FROM `asset_state` WHERE epc = 'PAL-0007' ORDER BY seen_at DESC LIMIT 1
```

```sql
SELECT detected_at, anomaly_type, anomaly_subject, recommended_action, action_summary FROM `asset_actions` ORDER BY detected_at DESC LIMIT 10
```

## 8. (Optional) Ask your coding agent about the warehouse

1. Register RTCE with your coding agent, then restart it:

    ```bash
    uv run setup-rtce
    ```

2. Start your coding agent in the `quickstart-streamhouse` folder and ask:

    ```text
    What topics do I have access to in the Real-Time Context Engine?
    ```

    ```text
    Which pallets are in the cold room right now?
    ```

    ```text
    Has the agent raised anything for PAL-0007, and why?
    ```

    ```text
    Which zones have had a condition anomaly, and what did the agent recommend?
    ```

## Design notes

* **Windows remove the duplicates.** A tag read 30 times in 10 seconds becomes one row with `raw_reads = 30`. The read count is kept because it tells a confirmed location from a stray read, and the agent uses it to choose between `RECOUNT` and `HOLD SAP POSTING`.
* **The temporal join matters.** Each read is compared with what SAP expected at the moment of the read, not what it expects now. Without that, every SAP update would rewrite history.
* **An authorised move is silent.** `PAL-0009` and `PAL-0007` pass the same gate in the same direction. Only the one without a dispatch order becomes an anomaly.
* **One event shape for the agent.** `asset_anomalies` carries a type, a subject, a zone and a text description. Adding a fourth kind of anomaly means adding a branch there, not changing the agent.
* **Joins stay in Flink, lookups go to Lightning.** Flink does the joins, windows and anomaly detection. Lightning Tables answer the point lookups: one asset, one zone, the latest actions.

## Limitations and next steps

* The data is simulated. The next step is real readers and SAP through connectors in place of the generator.
* Direction comes from the portal's own IN or OUT signal. Inferring a path from the sequence of readers is not built.
* The agent answers once per window while an anomaly lasts. Suppressing repeats for the same subject would cut model calls further.
* For a condition anomaly, the list of assets in the zone comes from a Lightning Query. Giving the agent that lookup as a tool over RTCE would let it name the pallets in its own answer.

## Run the lab again or tear it down

Stop the simulator with **Ctrl-C**, then drop this entry's objects in the SQL workspace:

```sql
DROP TABLE IF EXISTS `asset_actions`;
DROP AGENT IF EXISTS `asset_agent`;
DROP TABLE IF EXISTS `asset_anomalies`;
DROP TABLE IF EXISTS `zone_conditions`;
DROP TABLE IF EXISTS `asset_state`;
DROP TABLE IF EXISTS `sensor_readings`;
DROP TABLE IF EXISTS `rfid_reads`;
DROP TABLE IF EXISTS `sap_expected`;
```

Start over from [Section 1](#1-create-the-source-tables), or tear everything down:

```bash
uv run destroy
```

## Troubleshooting

<details>
<summary>Common issues and fixes</summary>

- **The simulator stops with `Could not read the sap_expected-key schema`.** Create the source tables in Section 1 first.
- **`asset_state` is empty.** The simulator must be running. The join is an inner temporal join, so a read with no SAP version is dropped.
- **No `CONDITION` anomaly.** `ML_DETECT_ANOMALIES` needs 12 windows of normal readings per sensor (`minTrainingSize = 12`). Wait for the next cycle.
- **Agent fields are null but `raw_response` has text.** Inspect `SELECT anomaly_type, raw_response FROM asset_actions LIMIT 5;`. If `raw_response` is empty, check that your org can use Confluent-hosted models: `DESCRIBE MODEL llm_textgen_model;` should show `'provider' = 'confluent'`.
- **`No Agentic Pit Decisions credential card`.** Run `uv run deploy` again and choose Agentic Pit Decisions.

</details>

---

**← Back to Overview**: [Main README](../../README.md)
