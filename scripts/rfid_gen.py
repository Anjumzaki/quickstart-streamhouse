"""RFID asset simulator: produces `rfid_reads`, `sap_expected` and `sensor_readings`.

    uv run python -m scripts.rfid_gen              # live, loops forever
    uv run python -m scripts.rfid_gen --extra 200  # add 200 background assets for volume
    uv run python -m scripts.rfid_gen --seed 7     # reproducible noise
    uv run python -m scripts.rfid_gen --dry-run    # print the scenario, no Kafka

It reuses the credential card `uv run deploy` wrote, exactly like `uv run f1-race`.
Create the three source tables first (docs/rfid-asset-intelligence/sql/01-sources.sql),
or the schemas this script serialises against will not exist.

One cycle is 6 minutes. All data is synthetic.

    0:00-2:30  everything normal (the anomaly detector trains on this)
    2:30-3:00  STOCK      PAL-0003 is read in STORAGE-B, SAP expects STORAGE-A
    3:10-3:40  MOVEMENT   PAL-0007 leaves through the dispatch gate with no dispatch order
    3:10-3:40  (quiet)    PAL-0009 leaves through the gate WITH an order: no anomaly
    3:50-4:20  CONDITION  the COLD-ROOM temperature sensor rises from about 4C to about 12C
    4:50-5:20  CONDITION  the STORAGE-A humidity sensor rises from about 45% to about 75%
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone

READS_TOPIC = "rfid_reads"
SAP_TOPIC = "sap_expected"
SENSOR_TOPIC = "sensor_readings"

CYCLE_SECONDS = 360
CHUNK_SECONDS = 2  # a device buffers reads and pushes one chunk every 2 seconds
SAP_REFRESH_SECONDS = 5  # SAP side is re-sent so the temporal join's watermark keeps moving
GATE = "DISPATCH-GATE"

# epc, sku, item name, home zone
ASSETS = [
    ("PAL-0001", "SKU-1001", "Hydraulic pump", "STORAGE-A"),
    ("PAL-0002", "SKU-1001", "Hydraulic pump", "STORAGE-A"),
    ("PAL-0003", "SKU-1002", "Control valve", "STORAGE-A"),
    ("PAL-0004", "SKU-2001", "Vaccine carton", "COLD-ROOM"),
    ("PAL-0005", "SKU-2001", "Vaccine carton", "COLD-ROOM"),
    ("PAL-0006", "SKU-3001", "Bearing set", "STORAGE-B"),
    ("PAL-0007", "SKU-3002", "Servo motor", "STORAGE-B"),
    ("PAL-0008", "SKU-3002", "Servo motor", "STORAGE-B"),
    ("PAL-0009", "SKU-4001", "Gearbox", "STORAGE-B"),
    ("PAL-0010", "SKU-5001", "Inbound crate", "RECEIVING"),
]

# Facility sensors: zone, metric, unit, normal value, noise. Add a row for any other
# sensor a facility has (vibration, door open, CO2): the pipeline treats them all alike.
SENSORS = [
    ("STORAGE-A", "temperature", "C", 22.0, 0.15),
    ("STORAGE-A", "humidity", "%", 45.0, 0.5),
    ("STORAGE-B", "temperature", "C", 22.0, 0.15),
    ("STORAGE-B", "humidity", "%", 45.0, 0.5),
    ("COLD-ROOM", "temperature", "C", 4.0, 0.1),
    ("COLD-ROOM", "humidity", "%", 60.0, 0.5),
    ("RECEIVING", "temperature", "C", 24.0, 0.15),
    ("RECEIVING", "humidity", "%", 50.0, 0.5),
]


def build_assets(extra: int) -> list[tuple]:
    zones = ["STORAGE-A", "STORAGE-B", "RECEIVING"]
    background = [(f"BGD-{i:05d}", f"SKU-9{i % 50:03d}", "Stock item", zones[i % 3]) for i in range(extra)]
    return ASSETS + background


def sap_row(asset: tuple, t: float) -> dict:
    """What SAP expects for this asset at second `t` of the cycle."""
    epc, sku, name, home = asset
    expected, authorized = home, False
    # PAL-0009 has a real dispatch order. SAP changes while the pallet is in transit
    # (unread from 2:50 to 3:10) and changes back 30s before the next cycle, so no
    # 10s window mixes old and new versions.
    if epc == "PAL-0009" and 175 <= t < 330:
        expected, authorized = GATE, True
    return {
        "epc": epc,
        "sku": sku,
        "item_name": name,
        "expected_zone": expected,
        "dispatch_authorized": authorized,
    }


def read_state(asset: tuple, t: float) -> tuple[str, str] | None:
    """(zone, portal direction) for this asset at second `t`, or None if it is not being read."""
    epc, _, _, home = asset
    zone, direction = home, "NONE"
    if epc == "PAL-0003" and 150 <= t < 180:
        zone = "STORAGE-B"  # put away in the wrong zone
    elif epc == "PAL-0007" and 190 <= t < 220:
        zone, direction = GATE, "OUT"  # leaves with no dispatch order
    elif epc == "PAL-0009":
        if 170 <= t < 190:
            return None  # on the forklift between storage and the gate: not read
        if 190 <= t < 220:
            zone, direction = GATE, "OUT"  # leaves with an order
        elif t >= 220:
            return None  # shipped: no more reads until the next cycle
    return zone, direction


def sensor_value(sensor: tuple, t: float) -> float:
    zone, metric, _, normal, noise = sensor
    value = normal
    if zone == "COLD-ROOM" and metric == "temperature" and 230 <= t < 260:
        value = 12.0  # cold chain break
    elif zone == "STORAGE-A" and metric == "humidity" and 290 <= t < 320:
        value = 75.0  # humidity excursion
    return round(value + random.gauss(0, noise), 2)


def reader_for(zone: str, epc: str) -> str:
    if zone == GATE:
        return "PORTAL-01"
    return f"HH-{zone[-1]}-{(sum(map(ord, epc)) % 4) + 1:02d}"


def now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def chunk_for(asset: tuple, t: float, ts_ms: int) -> list[dict]:
    """One device chunk: the same tag reported several times within the last CHUNK_SECONDS."""
    state = read_state(asset, t)
    if state is None:
        return []
    zone, direction = state
    return [
        {
            "epc": asset[0],
            "reader_id": reader_for(zone, asset[0]),
            "zone_id": zone,
            "portal_direction": direction,
            "rssi": round(random.uniform(-70, -45), 1),
            "event_time": ts_ms - random.randint(0, CHUNK_SECONDS * 1000 - 1),
        }
        for _ in range(random.randint(4, 8))
    ]


def sensor_rows(t: float, ts_ms: int) -> list[dict]:
    return [
        {
            "sensor_id": f"ENV-{sensor[0]}-{sensor[1].upper()}",
            "zone_id": sensor[0],
            "metric_name": sensor[1],
            "metric_unit": sensor[2],
            "reading_value": sensor_value(sensor, t),
            "event_time": ts_ms,
        }
        for sensor in SENSORS
    ]


def phase(t: float) -> str:
    if 150 <= t < 180:
        return "STOCK: PAL-0003 in the wrong zone"
    if 190 <= t < 220:
        return "MOVEMENT: PAL-0007 exits with no order (PAL-0009 exits with one)"
    if 230 <= t < 260:
        return "CONDITION: COLD-ROOM temperature rising"
    if 290 <= t < 320:
        return "CONDITION: STORAGE-A humidity rising"
    return "normal"


def make_clients(creds: str | None):
    from confluent_kafka import Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    from scripts.pit_decisions.card import load_card

    path, card = load_card(creds)
    print(f"Using credential card: {path}")

    def need(key: str) -> str:
        value = card.get(key)
        if not value:
            sys.exit(f"Credential card is missing {key}. Regenerate it with `uv run deploy`.")
        return value

    bootstrap = need("F1_KAFKA_BOOTSTRAP")
    bootstrap = bootstrap.split("://", 1)[-1] if "://" in bootstrap else bootstrap
    sr_client = SchemaRegistryClient(
        {
            "url": need("F1_SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": f"{need('F1_SR_API_KEY')}:{need('F1_SR_API_SECRET')}",
        }
    )
    serializer = AvroSerializer(
        sr_client, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True}
    )
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": need("F1_KAFKA_API_KEY"),
            "sasl.password": need("F1_KAFKA_API_SECRET"),
            "linger.ms": 50,
        }
    )

    # Flink registers a one-column primary key either as a bare string or as a record
    # wrapping the column. Look once and build the matching key payload.
    try:
        latest = sr_client.get_latest_version(f"{SAP_TOPIC}-key")
    except Exception as exc:  # noqa: BLE001
        sys.exit(
            f"Could not read the {SAP_TOPIC}-key schema ({exc}).\n"
            "  Create the source tables first: docs/rfid-asset-intelligence/sql/01-sources.sql"
        )
    parsed = json.loads(latest.schema.schema_str)
    is_record = isinstance(parsed, dict) and parsed.get("type") == "record"
    key_field = parsed["fields"][0]["name"] if is_record else None
    key_ctx = SerializationContext(SAP_TOPIC, MessageField.KEY)
    sap_ctx = SerializationContext(SAP_TOPIC, MessageField.VALUE)
    reads_ctx = SerializationContext(READS_TOPIC, MessageField.VALUE)
    sensor_ctx = SerializationContext(SENSOR_TOPIC, MessageField.VALUE)

    def send_sap(row: dict) -> None:
        key = {key_field: row["epc"]} if is_record else row["epc"]
        producer.produce(SAP_TOPIC, key=serializer(key, key_ctx), value=serializer(row, sap_ctx))

    def send_read(row: dict) -> None:
        producer.produce(READS_TOPIC, key=row["epc"].encode("utf-8"), value=serializer(row, reads_ctx))

    def send_sensor(row: dict) -> None:
        producer.produce(SENSOR_TOPIC, key=row["sensor_id"].encode("utf-8"), value=serializer(row, sensor_ctx))

    return producer, send_sap, send_read, send_sensor


def main() -> None:
    parser = argparse.ArgumentParser(description="RFID asset simulator")
    parser.add_argument("--creds", help="Path to a credential card (default: the one `uv run deploy` wrote)")
    parser.add_argument("--extra", type=int, default=0, help="Extra background assets, for volume")
    parser.add_argument("--seed", type=int, default=None, help="Seed for reproducible noise")
    parser.add_argument("--start-at", type=int, default=0, help="Start the cycle at this second (0-359)")
    parser.add_argument("--dry-run", action="store_true", help="Print events, do not connect to Kafka")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    assets = build_assets(args.extra)
    if args.dry_run:
        producer, send_sap, send_read, send_sensor = None, None, None, None
    else:
        producer, send_sap, send_read, send_sensor = make_clients(args.creds)

    def push_sap(t: float) -> None:
        ts = now_ms()
        for asset in assets:
            row = sap_row(asset, t) | {"event_time": ts}
            if send_sap:
                send_sap(row)
        if producer:
            producer.poll(0)

    start = time.time() - args.start_at
    total_reads = 0
    last_report = time.time()
    last_phase = ""

    # SAP first, then a short pause, so every read has an SAP version older than itself.
    push_sap(args.start_at % CYCLE_SECONDS)
    last_sap = time.time()
    if producer:
        producer.flush()
        time.sleep(CHUNK_SECONDS + 1)
    print(f"Simulating {len(assets)} assets and {len(SENSORS)} facility sensors. Ctrl-C to stop.")

    try:
        while True:
            t = (time.time() - start) % CYCLE_SECONDS
            if time.time() - last_sap >= SAP_REFRESH_SECONDS:
                push_sap(t)
                last_sap = time.time()

            ts = now_ms()
            for asset in assets:
                for row in chunk_for(asset, t, ts):
                    total_reads += 1
                    if send_read:
                        send_read(row)
            for row in sensor_rows(t, ts):
                if send_sensor:
                    send_sensor(row)
                elif row["sensor_id"] in ("ENV-COLD-ROOM-TEMPERATURE", "ENV-STORAGE-A-HUMIDITY"):
                    print("  sensor:", row["sensor_id"], row["reading_value"], row["metric_unit"])
            if producer:
                producer.poll(0)

            current = phase(t)
            if current != last_phase:
                print(f"[{int(t) // 60}:{int(t) % 60:02d}] {current}")
                last_phase = current
            if time.time() - last_report >= 10:
                print(f"  raw reads sent: {total_reads:,}  |  distinct assets: {len(assets)}")
                last_report = time.time()
            time.sleep(CHUNK_SECONDS)
    except KeyboardInterrupt:
        print("\nStopping.")
    finally:
        if producer:
            producer.flush(10)


if __name__ == "__main__":
    main()
