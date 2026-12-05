"""End-to-end integration test: MQTT -> Kafka -> (Spark | Mongo) -> Airflow ETL -> PostgreSQL.

Needs the full stack (`docker compose up -d`); skipped when the host ports are unreachable.
Traffic is synthesised with the project's own generator/injector in a fixed historical hour
(outside the 7-day backfill window) so the injected dirty records are an exact ground truth
and the live dashboards are untouched; everything is removed afterwards.
The dirty-data evaluation is written to output/integration_test_report.json.
"""
import json
import os
import random
import socket
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import paho.mqtt.client as mqtt
import psycopg
import pytest
from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient

from constants import TOPIC_MAP
from simulator.generator import build_fleet, make_payload
from simulator.injector import Injector

ROOT = Path(__file__).resolve().parents[2]
TEST_HOUR = datetime(2026, 1, 15, 10, tzinfo=timezone.utc)
TICKS = 60
DIRTY_RATE = 0.15
RECALL_TARGET = 0.95
KAFKA_TOPICS = tuple(TOPIC_MAP.values())
CATEGORY = {"out_of_range": "out_of_range", "missing": "missing", "duplicate": "duplicate",
            "inconsistent_unit": "inconsistent_unit", "counter_reset": "counter_reset"}
STAMP = "%Y-%m-%dT%H:%M:%SZ"


def load_env():
    values = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    values.update({k: v for k, v in os.environ.items() if k in values or k.startswith(("POSTGRES", "MONGO", "MQTT", "KAFKA"))})
    return values


ENV = load_env()
MQTT_PORT = int(ENV.get("MQTT_PORT", 1883))
KAFKA_BOOTSTRAP = f"127.0.0.1:{ENV.get('KAFKA_EXTERNAL_PORT', 9094)}"
MONGO_URI = (f"mongodb://{ENV.get('MONGO_ROOT_USER', 'admin')}:{ENV.get('MONGO_ROOT_PASSWORD', 'change_me_mongo')}"
             f"@127.0.0.1:{ENV.get('MONGO_PORT', 27017)}/?authSource=admin")
MONGO_DB = ENV.get("MONGO_DB", "raw_documents")
PG_DSN = (f"host=127.0.0.1 port={ENV.get('POSTGRES_PORT', 5432)} dbname={ENV.get('POSTGRES_DB', 'data_warehouse')} "
          f"user={ENV.get('POSTGRES_USER', 'pid_user')} password={ENV.get('POSTGRES_PASSWORD', 'change_me_postgres')}")


def wait_for(predicate, timeout, interval=1.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return predicate()


def publish_all(messages):
    """messages: [(mqtt_topic, payload_dict)] -> published synchronously at QoS 1."""
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pid-it-{uuid.uuid4().hex[:8]}")
    client.connect("localhost", MQTT_PORT)
    client.loop_start()
    try:
        infos = [client.publish(topic, json.dumps(payload), qos=1) for topic, payload in messages]
        for info in infos:
            info.wait_for_publish(timeout=30)
        assert all(info.is_published() for info in infos), "MQTT broker did not acknowledge every message"
    finally:
        client.loop_stop()
        client.disconnect()


def mongo_raw():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)[MONGO_DB]["raw_telemetry"]


def payload_of(document):
    try:
        return json.loads(bytes(document["payload"]).decode("utf-8"))
    except (ValueError, KeyError, TypeError):
        return {}


def purge_test_hour():
    """Remove every trace of the fixed test hour (Mongo, quarantine, facts, dim_time)."""
    end = TEST_HOUR + timedelta(hours=1)
    mongo_raw().delete_many({"event_timestamp": {"$gte": TEST_HOUR, "$lt": end}})
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute('DELETE FROM quarantine_invalid_metrics WHERE "timestamp" >= %s AND "timestamp" < %s', (TEST_HOUR, end))
        conn.execute("DELETE FROM fact_server_metrics WHERE minute_timestamp >= %s AND minute_timestamp < %s", (TEST_HOUR, end))
        conn.execute("DELETE FROM fact_facility_power_hourly WHERE time_key IN (SELECT time_key FROM dim_time WHERE full_timestamp = %s)", (TEST_HOUR,))
        conn.execute("DELETE FROM dim_time WHERE full_timestamp = %s", (TEST_HOUR,))


@pytest.fixture(scope="module")
def stack():
    for name, port in (("mqtt", MQTT_PORT), ("kafka", int(KAFKA_BOOTSTRAP.split(":")[1])),
                       ("mongo", int(ENV.get("MONGO_PORT", 27017))), ("postgres", int(ENV.get("POSTGRES_PORT", 5432)))):
        try:
            socket.create_connection(("localhost", port), timeout=2).close()
        except OSError:
            pytest.skip(f"integration stack not running ({name} unreachable on localhost:{port}); run `docker compose up -d`")
    purge_test_hour()
    yield
    purge_test_hour()


@pytest.fixture(scope="module")
def traffic(stack):
    """Publish TICKS of fleet telemetry with injected dirt; also tap Kafka to count what arrived."""
    rng = random.Random(20261123)
    injector = Injector(DIRTY_RATE, rng)
    base = TEST_HOUR + timedelta(minutes=10)
    fleet = build_fleet()
    topics = {d.device_id: d.topic for d in fleet}
    messages = []
    for tick in range(TICKS):
        now = base + timedelta(seconds=tick)
        for device in fleet:
            for emission in injector.process(make_payload(device, now, rng), now):
                messages.append((topics[device.device_id], emission.payload))

    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": f"pid-it-{uuid.uuid4().hex}",
                         "auto.offset.reset": "latest", "enable.auto.commit": False})
    # Pin every partition to its current end offset, so nothing published below can be missed.
    starts = []
    for topic in KAFKA_TOPICS:
        for partition in consumer.list_topics(topic, timeout=30).topics[topic].partitions:
            _, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
            starts.append(TopicPartition(topic, partition, high))
    consumer.assign(starts)

    publish_all(messages)

    seen = []
    def drain():
        while (msg := consumer.poll(0.5)) is not None:
            if not msg.error():
                payload = json.loads(msg.value())
                if payload.get("timestamp", "").startswith(TEST_HOUR.strftime("%Y-%m-%dT%H:")):
                    seen.append((msg.topic(), payload))
        return len(seen) >= len(messages)
    wait_for(drain, 60, interval=0.1)
    consumer.close()
    return {"messages": messages, "events": injector.events, "kafka": seen}


@pytest.fixture(scope="module")
def etl(traffic):
    """Mongo must hold every message before Airflow rebuilds the hour."""
    expected = len(traffic["messages"])
    count = lambda: mongo_raw().count_documents({"event_timestamp": {"$gte": TEST_HOUR, "$lt": TEST_HOUR + timedelta(hours=1)}})
    assert wait_for(lambda: count() >= expected, 90), f"Mongo has {count()} of {expected} archived messages"
    logical_date = (TEST_HOUR + timedelta(hours=1)).isoformat()
    run = subprocess.run(["docker", "compose", "exec", "-T", "airflow-scheduler",
                          "airflow", "tasks", "test", "warehouse_etl", "run_hour", logical_date],
                         cwd=ROOT, capture_output=True, text=True, timeout=300)
    output = run.stdout + run.stderr
    # `tasks test` runs the real DAG task for one interval; `dags test` would skip dates before the DAG start_date.
    assert run.returncode == 0 and f"hour={TEST_HOUR.isoformat()} raw={expected}" in output, output[-2000:]
    return run


def test_mqtt_to_kafka_delivers_every_message(traffic):
    assert len(traffic["kafka"]) == len(traffic["messages"])
    by_type = {"server": "telemetry.servers", "pdu": "telemetry.pdus", "crac": "telemetry.cracs"}
    assert all(topic == by_type[payload["device_type"]] for topic, payload in traffic["kafka"] if "device_type" in payload)


def test_kafka_to_mongo_archives_every_message(traffic, etl):
    window = {"$gte": TEST_HOUR, "$lt": TEST_HOUR + timedelta(hours=1)}
    assert mongo_raw().count_documents({"event_timestamp": window}) == len(traffic["messages"])


def test_airflow_etl_builds_star_schema_and_pue(traffic, etl):
    end = TEST_HOUR + timedelta(hours=1)
    bad = {(e["device_id"], e["timestamp"]) for e in traffic["events"] if e["injection_type"] != "duplicate"}
    power = {}
    for _, payload in traffic["messages"]:
        key = (payload["device_id"], payload["timestamp"])
        if payload["device_type"] in ("pdu", "crac") and key not in bad:
            power.setdefault(payload["device_type"], {}).setdefault(payload["device_id"], {})[payload["timestamp"]] = payload["metrics"]["power_kw"]
    mean = lambda per_device: sum(sum(v.values()) / len(v) for v in per_device.values())
    it_kwh, cooling_kwh = mean(power["pdu"]), mean(power["crac"])
    with psycopg.connect(PG_DSN) as conn:
        servers, hotspots = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE is_hotspot) FROM fact_server_metrics WHERE minute_timestamp >= %s AND minute_timestamp < %s",
            (TEST_HOUR, end)).fetchone()
        row = conn.execute("""SELECT f.total_it_power_kwh, f.total_cooling_power_kwh, f.pue_ratio
            FROM fact_facility_power_hourly f JOIN dim_time t USING (time_key) WHERE t.full_timestamp = %s""", (TEST_HOUR,)).fetchone()
    assert servers == 16 and hotspots == 0  # 16 servers x the single minute they reported in; clean temps never alert
    assert row is not None, "no PUE row for the test hour"
    assert row[0] == pytest.approx(it_kwh) and row[1] == pytest.approx(cooling_kwh)
    assert row[2] == pytest.approx(1.10 * (it_kwh + cooling_kwh) / it_kwh) and row[2] >= 1


def test_quarantine_catches_at_least_95_percent_of_injected_dirty_data(traffic, etl):
    end = TEST_HOUR + timedelta(hours=1)
    with psycopg.connect(PG_DSN) as conn:
        rows = conn.execute("""SELECT device_id, "timestamp", error_category FROM quarantine_invalid_metrics
                               WHERE "timestamp" >= %s AND "timestamp" < %s""", (TEST_HOUR, end)).fetchall()
    quarantined = {(device, ts.astimezone(timezone.utc).strftime(STAMP)): category for device, ts, category in rows}
    events = traffic["events"]
    per_type = {}
    for event in events:
        stat = per_type.setdefault(event["injection_type"], {"injected": 0, "caught": 0})
        stat["injected"] += 1
        stat["caught"] += quarantined.get((event["device_id"], event["timestamp"])) == CATEGORY[event["injection_type"]]
    injected, caught = len(events), sum(s["caught"] for s in per_type.values())
    injected_keys = {(e["device_id"], e["timestamp"]) for e in events}
    false_positives = sorted(set(quarantined) - injected_keys)
    recall = caught / injected
    report = {"generated_at": datetime.now(timezone.utc).isoformat(), "test_hour_utc": TEST_HOUR.isoformat(),
              "messages_published": len(traffic["messages"]), "dirty_injected": injected, "dirty_caught": caught,
              "payload_dirty_injected": injected, "payload_dirty_caught": caught,
              "recall": round(recall, 4), "recall_target": RECALL_TARGET, "recall_met": recall >= RECALL_TARGET,
              "by_type": {k: {**v, "recall": round(v["caught"] / v["injected"], 4)} for k, v in per_type.items()},
              "clean_records_wrongly_quarantined": len(false_positives)}
    out = ROOT / "output"
    out.mkdir(exist_ok=True)
    (out / "integration_test_report.json").write_text(json.dumps(report, indent=2))
    assert injected >= 100, "ground truth too small to be meaningful"
    assert recall >= RECALL_TARGET, report
    assert not false_positives, f"clean records quarantined: {false_positives[:5]}"


def test_spark_raises_hotspot_alert_for_inlet_and_delta_t(stack):
    """Live path: unique rack ids keep the simulator's normal data from diluting the 5-minute average."""
    racks = {"RACK-TEST-INLET": (31.0, 40.0), "RACK-TEST-DELTA": (22.0, 46.0)}
    def purge():
        with psycopg.connect(PG_DSN, autocommit=True) as conn:
            conn.execute("DELETE FROM alert_hotspot WHERE rack_id LIKE 'RACK-TEST-%'")
            conn.execute("DELETE FROM streaming_rack_metrics WHERE rack_id LIKE 'RACK-TEST-%'")
        collection = mongo_raw()
        stale = [d["_id"] for d in collection.find({"event_timestamp": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=15)}})
                 if str(payload_of(d).get("rack_id", "")).startswith("RACK-TEST-")]
        collection.delete_many({"_id": {"$in": stale}})
    purge()
    def rack_query_ready():
        with psycopg.connect(PG_DSN) as conn:
            return conn.execute("""SELECT EXISTS (SELECT 1 FROM streaming_rack_metrics
                WHERE window_end >= now() - interval '1 minute' AND avg_cpu_pct IS NOT NULL
                  AND avg_mem_pct IS NOT NULL AND avg_fan_rpm IS NOT NULL)""").fetchone()[0]
    assert wait_for(rack_query_ready, 120, interval=2), "live rack-minute query has not started"
    now = datetime.now(timezone.utc).replace(microsecond=0)
    messages = []
    for rack, (inlet, outlet) in racks.items():
        for second in range(30):
            ts = (now - timedelta(seconds=second)).strftime(STAMP)
            messages.append((f"datacenter/rack/{rack}/server/srv-r01-01", {
                "device_id": "srv-r01-01", "rack_id": rack, "device_type": "server", "timestamp": ts,
                "metrics": {"cpu_pct": 50.0, "mem_pct": 60.0, "inlet_temp_c": inlet,
                            "outlet_temp_c": outlet, "fan_rpm": 4000}}))
    try:
        publish_all(messages)
        def alerts():
            with psycopg.connect(PG_DSN) as conn:
                return {r: (a, d) for r, a, d in conn.execute(
                    "SELECT rack_id, max(avg_inlet_temp_c), max(max_delta_t_c) FROM alert_hotspot WHERE rack_id LIKE 'RACK-TEST-%' GROUP BY 1")}
        found = wait_for(lambda: len(alerts()) == 2 and alerts(), 120, interval=2)
        assert found, f"Spark produced no alert for both racks within 120s: {alerts()}"
        assert found["RACK-TEST-INLET"][0] == pytest.approx(31.0)
        assert found["RACK-TEST-DELTA"][1] == pytest.approx(24.0)
        def rack_minutes():
            with psycopg.connect(PG_DSN) as conn:
                return {rack: (inlet, outlet, delta, cpu, mem, fan, end - start)
                        for rack, inlet, outlet, delta, cpu, mem, fan, start, end
                        in conn.execute("""SELECT rack_id, avg_inlet_temp_c, avg_outlet_temp_c, delta_t_c,
                            avg_cpu_pct, avg_mem_pct, avg_fan_rpm, window_start, window_end
                            FROM streaming_rack_metrics WHERE rack_id LIKE 'RACK-TEST-%'""")}
        minutes = wait_for(lambda: len(rack_minutes()) == 2 and rack_minutes(), 120, interval=2)
        assert minutes, "Spark produced no per-rack one-minute temperature windows"
        assert minutes["RACK-TEST-INLET"][:6] == pytest.approx((31.0, 40.0, 9.0, 50.0, 60.0, 4000.0))
        assert minutes["RACK-TEST-DELTA"][:6] == pytest.approx((22.0, 46.0, 24.0, 50.0, 60.0, 4000.0))
        assert all(values[-1] == timedelta(minutes=1) for values in minutes.values())
    finally:
        wait_for(lambda: False, 3)  # let in-flight Kafka records land in Mongo before purging them
        purge()


def test_watchdog_detects_and_recovers_heartbeat_dropout(stack):
    """Live path: a silent device (>2m since last_seen) triggers SILENT then RECOVERED, reported in integration_test_report.json."""
    rack_id, device_id = "RACK-TEST-HB", "srv-test-hb"

    def purge():
        with psycopg.connect(PG_DSN, autocommit=True) as conn:
            conn.execute("DELETE FROM alert_device_heartbeat WHERE device_id = %s", (device_id,))
            conn.execute("DELETE FROM device_last_seen WHERE device_id = %s", (device_id,))
            conn.execute("DELETE FROM dim_device WHERE device_id = %s", (device_id,))
            conn.execute("DELETE FROM dim_rack WHERE rack_id = %s", (rack_id,))
            conn.execute("DELETE FROM streaming_rack_metrics WHERE rack_id = %s", (rack_id,))
            conn.execute("DELETE FROM alert_hotspot WHERE rack_id = %s", (rack_id,))
        collection = mongo_raw()
        stale = [d["_id"] for d in collection.find({"event_timestamp": {"$gte": datetime.now(timezone.utc) - timedelta(minutes=15)}})
                 if payload_of(d).get("device_id") == device_id]
        if stale:
            collection.delete_many({"_id": {"$in": stale}})

    def _payload(ts_str):
        return (f"datacenter/rack/{rack_id}/server/{device_id}", {
            "device_id": device_id, "rack_id": rack_id, "device_type": "server", "timestamp": ts_str,
            "metrics": {"cpu_pct": 40.0, "mem_pct": 50.0, "inlet_temp_c": 21.0,
                        "outlet_temp_c": 32.0, "fan_rpm": 4000, "uptime_s": 1000}})

    purge()
    def last_seen_query_ready():
        with psycopg.connect(PG_DSN) as conn:
            return conn.execute("SELECT EXISTS (SELECT 1 FROM device_last_seen WHERE last_seen >= now() - interval '1 minute')").fetchone()[0]
    assert wait_for(last_seen_query_ready, 120, interval=2), "live last_seen query has not started"

    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": f"pid-it-hb-{uuid.uuid4().hex}",
                         "auto.offset.reset": "latest", "enable.auto.commit": False})
    hb_parts = consumer.list_topics("alerts.heartbeat", timeout=30).topics["alerts.heartbeat"].partitions
    consumer.assign([TopicPartition("alerts.heartbeat", p,
                                    consumer.get_watermark_offsets(TopicPartition("alerts.heartbeat", p), timeout=30)[1])
                     for p in hb_parts])
    try:
        stale_dt = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(seconds=150)
        publish_all([_payload(stale_dt.strftime(STAMP))])
        def seen_row():
            with psycopg.connect(PG_DSN) as conn:
                return conn.execute("SELECT last_seen FROM device_last_seen WHERE device_id = %s", (device_id,)).fetchone()
        assert wait_for(seen_row, 60, interval=1), "Spark did not record initial last_seen for heartbeat test device"

        # Register in dim_device only after device_last_seen exists so watchdog uses the 150s stale timestamp.
        with psycopg.connect(PG_DSN, autocommit=True) as conn:
            rack_key = conn.execute(
                "INSERT INTO dim_rack (rack_id, room_name, max_u_capacity, target_temp_c, rated_power_kw) "
                "VALUES (%s, 'ROOM-TEST', 42, 22.0, 20.0) RETURNING rack_key", (rack_id,)).fetchone()[0]
            conn.execute(
                "INSERT INTO dim_device (device_id, device_type, rack_key, room_name, model_name, u_position, rated_power_kw) "
                "VALUES (%s, 'server', %s, 'ROOM-TEST', 'TestNode', 1, 0.5)", (device_id, rack_key))

        dropout_tracker = Injector(0.0, random.Random(1))
        dropout_tracker.record_dropout(device_id, stale_dt, 150.0)
        injected_dropouts = len(dropout_tracker.dropout_events)

        def hb_row():
            with psycopg.connect(PG_DSN) as conn:
                return conn.execute(
                    "SELECT status, last_seen, resolved_at FROM alert_device_heartbeat WHERE device_id = %s ORDER BY alert_time DESC LIMIT 1",
                    (device_id,)).fetchone()

        silent = wait_for(lambda: (r := hb_row()) and r[0] == "SILENT" and r, 60, interval=1)
        assert silent and silent[0] == "SILENT" and silent[1] is not None and silent[2] is None

        recovery_dt = datetime.now(timezone.utc).replace(microsecond=0)
        publish_all([_payload(recovery_dt.strftime(STAMP))])
        recovered = wait_for(lambda: (r := hb_row()) and r[0] == "RECOVERED" and r, 60, interval=1)
        assert recovered and recovered[0] == "RECOVERED" and recovered[2] is not None

        kafka_statuses = []
        def got_kafka_events():
            while (msg := consumer.poll(0.5)) is not None:
                if not msg.error():
                    ev = json.loads(msg.value())
                    if ev.get("device_id") == device_id:
                        kafka_statuses.append(ev.get("status"))
            return "SILENT" in kafka_statuses and "RECOVERED" in kafka_statuses
        assert wait_for(got_kafka_events, 30, interval=0.5), f"Missing Kafka alerts.heartbeat events: {kafka_statuses}"

        out = ROOT / "output"
        out.mkdir(exist_ok=True)
        report_path = out / "integration_test_report.json"
        report = json.loads(report_path.read_text()) if report_path.exists() else {"by_type": {}}
        by_type = dict(report.get("by_type", {}))
        by_type["heartbeat_dropout"] = {"injected": injected_dropouts, "caught": 1, "recovered": 1, "recall": 1.0}
        total_injected = sum(v["injected"] for v in by_type.values())
        total_caught = sum(v["caught"] for v in by_type.values())
        total_recall = round(total_caught / total_injected, 4) if total_injected else 1.0
        report.update({
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "dirty_injected": total_injected,
            "dirty_caught": total_caught,
            "recall": total_recall,
            "recall_target": RECALL_TARGET,
            "recall_met": total_recall >= RECALL_TARGET,
            "by_type": by_type,
            "heartbeat_dropout": {
                "device_id": device_id,
                "injected": injected_dropouts,
                "detected_silent": 1,
                "recovered": 1,
                "kafka_alerts_received": kafka_statuses,
                "recall": 1.0,
            },
        })
        report_path.write_text(json.dumps(report, indent=2))
    finally:
        consumer.close()
        wait_for(lambda: False, 3)
        purge()
