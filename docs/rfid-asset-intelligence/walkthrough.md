# RFID Asset Intelligence Agent

A hackathon entry for Confluent AI Day: Streamhouse Edition. It uses **Streaming Agents** and **Lightning Tables** together to answer three questions about every tagged asset in a warehouse, in real time:

1. **Is it there?** RFID reads compared with what SAP expects.
2. **Is it going where it should?** Portal direction checked against dispatch orders.
3. **Are conditions right?** Facility sensors (temperature, humidity, or whatever the site has) checked against their learned normal range.

The agent only runs when the answer to one of them is no.

All data in this lab is synthetic.

## The problem

ERP and warehouse systems count by item number: 40 units of one item is one record with quantity 40. RFID gives every unit its own identity, so the same count is 40 records. Readers work at machine speed, report the same tag many times, and push in chunks from many devices at once. A request-and-response backend cannot absorb that, so the problems below are found hours or days late, in the next count or report:

| Blind spot | Business cost |
|---|---|
| Stock in the wrong place | Orders stall, counts are repeated, audits fail |
| Assets leaving with no dispatch order | Loss, found only at the next count |
| A cold room out of range | Without knowing which pallets were inside, the whole room is at risk |

## Architecture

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

| Confluent piece | Its job here |
|---|---|
| Kafka topics | RFID reads, SAP expectations and facility sensor readings arrive as events |
| Flink SQL | Collapses duplicate reads into one row per asset per 10 seconds and joins them with SAP |
| Built-in ML function | `ML_DETECT_ANOMALIES` learns each sensor's normal range and flags readings that leave it |
| Streaming Agent | `asset_agent` receives each anomaly and writes an action, a priority, a likely cause and its reasoning |
| Lightning Tables | `asset_state` becomes a live asset register: where is this item right now, with no extra database |
| Real-Time Context Engine | Serves those tables over MCP to coding agents and other applications |

## Reproduce it

### 0. Prerequisites

The same as the [Agentic Pit Decisions walkthrough](../agentic-pit-decisions/walkthrough.md): Git, `uv`, Terraform, the Confluent CLI and a Confluent Cloud account. Deploy that lab once, because this entry reuses its cluster, compute pool, credential card and hosted model (`llm_textgen_model`):

```bash
uv run deploy
```

Choose **Agentic Pit Decisions**. If `uv run f1-race` is running, stop it so the racing agent is not using the model.

### 1. Create the source tables

```bash
uv run f1-sql --file docs/rfid-asset-intelligence/sql/01-sources.sql
```

Or paste the three statements from [`sql/01-sources.sql`](./sql/01-sources.sql) into the Flink SQL workspace, one per cell.

### 2. Start the data

In a terminal, and leave it running:

```bash
uv run python -m scripts.rfid_gen
```

It simulates 10 tagged pallets and 8 facility sensors, and prints each phase as it happens. Add `--extra 200` for more volume and `--seed 7` for reproducible noise.

### 3. Create the pipeline, the agent and its actions

In a second terminal:

```bash
uv run f1-sql --file docs/rfid-asset-intelligence/sql/02-pipeline.sql
```

Or paste the five statements from [`sql/02-pipeline.sql`](./sql/02-pipeline.sql) into the SQL workspace, one per cell.

### 4. Watch the agent

The generator repeats a 6-minute cycle. The anomaly detector needs about 2 minutes of normal data first.

| Time in cycle | What happens | Expected action |
|---|---|---|
| 2:30 | `PAL-0003` is read in STORAGE-B, SAP expects STORAGE-A | `RECOUNT` |
| 3:10 | `PAL-0007` leaves through the dispatch gate with no dispatch order | `ALERT SUPERVISOR` |
| 3:10 | `PAL-0009` leaves through the gate with an order | Nothing: the agent is not called |
| 3:50 | The COLD-ROOM temperature sensor rises from about 4 C to about 12 C | `MAINTENANCE REQUEST` |
| 4:50 | The STORAGE-A humidity sensor rises from about 45% to about 75% | `MAINTENANCE REQUEST` |

In the SQL workspace:

```sql
SELECT detected_at, anomaly_type, anomaly_subject, recommended_action, action_priority, action_summary, likely_cause
FROM `asset_actions`;
```

The contrast that matters: thousands of raw reads go in, a handful of decisions come out.

```sql
SELECT COUNT(*) AS raw_reads FROM `rfid_reads`;
```

```sql
SELECT COUNT(*) AS agent_decisions FROM `asset_actions`;
```

An anomaly that lasts 30 seconds spans three 10-second windows, so the agent may answer up to three times for it.

### 5. Enable Lightning Tables

In Confluent Cloud, open **Topics** and click **+ Enable** in the **Lightning Tables** column for `asset_state`, `zone_conditions` and `asset_actions`. Flink output reaches a Lightning Table about once a minute.

Then query the live asset register:

```bash
uv run setup-rtce --lightning asset_state --run
```

To write your own query, run it without `--run` and edit the `query` in the command it prints. Lightning returns at most 200 rows and rejects `COUNT` and `GROUP BY`.

Where is one asset right now?

```sql
SELECT epc, item_name, current_zone, expected_zone, seen_at FROM `asset_state` WHERE epc = 'PAL-0007' ORDER BY seen_at DESC LIMIT 1
```

Which tagged assets are in the cold room, for example after a temperature anomaly?

```sql
SELECT epc, item_name, seen_at FROM `asset_state` WHERE current_zone = 'COLD-ROOM' ORDER BY seen_at DESC LIMIT 20
```

What did the agent decide most recently?

```sql
SELECT detected_at, anomaly_type, anomaly_subject, recommended_action, action_summary FROM `asset_actions` ORDER BY detected_at DESC LIMIT 10
```

### 6. Ask a coding agent (optional)

```bash
uv run setup-rtce
```

Restart Claude Code or Codex, then ask in plain language, for example: "Which pallets are in the cold room right now, and has the agent raised anything for that zone?"

## Troubleshooting

* **`asset_state` is empty:** the generator must be running, and `sap_expected` must have rows. The join is an inner temporal join, so a read with no SAP version is dropped.
* **No CONDITION anomaly:** the detector needs 12 windows (2 minutes) of normal readings per sensor before it can flag anything.
* **Agent columns are NULL:** check `raw_response` in `asset_actions` to see what the model returned.

## Clean up

Stop the generator, then run these in the SQL workspace:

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
