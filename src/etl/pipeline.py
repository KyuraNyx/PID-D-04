"""Hourly event-time raw telemetry -> validated, enriched warehouse facts.

Each hour is rebuilt transactionally from Mongo. Archive document ids make quarantine
replays idempotent; a failed hour leaves the previous complete warehouse snapshot.
"""
import json
import logging
import math
import os
from dataclasses import astuple, dataclass
from datetime import datetime, timedelta

import pandas as pd
import psycopg
from pymongo import MongoClient

from constants import FACILITY_OVERHEAD_FACTOR, HOTSPOT_DELTA_T_C, HOTSPOT_INLET_C, TOPIC_MAP

log = logging.getLogger("warehouse_etl")


@dataclass(frozen=True)
class RejectionRecord:
    """One quarantined input; field order matches the quarantine_invalid_metrics insert."""
    source_id: str
    device_id: str | None
    timestamp: datetime | None
    raw_payload: str
    failure_reason: str
    error_category: str


REQUIRED = {
    "server": ("cpu_pct", "mem_pct", "inlet_temp_c", "outlet_temp_c", "fan_rpm", "uptime_s"),
    "pdu": ("power_kw", "current_a", "voltage_v"),
    "crac": ("power_kw", "supply_temp_c"),
}
# Unit every metric must be reported in; senders may declare another one via a "units" field.
CANONICAL_UNITS = {"inlet_temp_c": "degC", "outlet_temp_c": "degC", "supply_temp_c": "degC", "power_kw": "kW"}


def master_data():
    import pymysql  # only the metadata fetch needs MySQL; keeps validators importable without it
    connection = pymysql.connect(host=os.environ["MYSQL_HOST"], user=os.environ["MYSQL_USER"],
                                  password=os.environ["MYSQL_PASSWORD"], database=os.environ["MYSQL_DB"],
                                  cursorclass=pymysql.cursors.DictCursor)
    try:
        with connection.cursor() as cur:
            cur.execute("SELECT rack_id, room_name, max_u_capacity, target_temp_c, rated_power_kw FROM master_racks")
            racks = {row["rack_id"]: row for row in cur.fetchall()}
            cur.execute("SELECT device_id, rack_id, room_id, device_type, model_name, u_position, rated_power_kw FROM master_devices")
            devices = {row["device_id"]: row for row in cur.fetchall()}
            cur.execute("SELECT device_type, metric_name, critical_min, critical_max FROM master_thresholds")
            thresholds = {(row["device_type"], row["metric_name"]): row for row in cur.fetchall()}
        if not racks or not devices or not thresholds:
            raise RuntimeError("MySQL master metadata is empty")
        return racks, devices, thresholds
    finally:
        connection.close()


def _parse_payload(document):
    # Mongo keeps exact bytes; PostgreSQL TEXT cannot contain NUL characters.
    source = bytes(document.get("payload") or b"").decode("utf-8", errors="replace")
    raw = source.replace("\x00", "\\u0000")
    try:
        payload = json.loads(source)
    except (ValueError, TypeError):
        return raw, None, "MALFORMED_JSON"
    if not isinstance(payload, dict):
        return raw, None, "MALFORMED_OBJECT"
    return raw, payload, None


def _parse_timestamp(timestamp):
    try:
        instant = pd.Timestamp(timestamp)
        if instant.tzinfo is None or pd.isna(instant):
            raise ValueError("timestamp must have timezone")
        return instant.tz_convert("UTC").to_pydatetime()
    except (ValueError, TypeError, OverflowError):
        return None


def _validate_identity(payload, document, devices, racks, instant):
    device_id = payload.get("device_id")
    device = devices.get(device_id) if isinstance(device_id, str) else None
    kind = payload.get("device_type")
    if not device or not instant or kind not in REQUIRED or device["device_type"] != kind:
        return None, None, ("MISSING_OR_UNKNOWN_ID_TYPE_TIMESTAMP", "missing")
    rack_id = device["rack_id"]
    if rack_id and (rack_id not in racks or payload.get("rack_id") != rack_id):
        return None, None, ("MISSING_OR_INVALID_RACK", "missing")
    if not rack_id and payload.get("room_id") != device["room_id"]:
        return None, None, ("MISSING_OR_INVALID_ROOM", "missing")
    if document.get("topic") != TOPIC_MAP[kind]:
        return None, None, ("WRONG_TOPIC", "malformed")
    return kind, rack_id, None


def _validate_metrics(payload, kind, thresholds):
    metrics = payload.get("metrics")
    if not isinstance(metrics, dict):
        return None, ("MISSING_METRICS", "missing")
    units = payload.get("units")
    if units is not None:
        declared = units if isinstance(units, dict) else {"units": units}
        for metric, unit in declared.items():
            if unit != CANONICAL_UNITS.get(metric):
                return None, (f"INCONSISTENT_UNIT:{metric}", "inconsistent_unit")
    numbers = {}
    for name in REQUIRED[kind]:
        value = metrics.get(name)
        if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
            return None, (f"MISSING_METRIC:{name}", "missing")
        bounds = thresholds.get((kind, name))
        if not bounds:
            raise RuntimeError(f"No master threshold for {kind}.{name}")
        if not math.isfinite(value) or value < bounds["critical_min"] or value > bounds["critical_max"]:
            return None, (f"OUT_OF_RANGE:{name}", "out_of_range")
        numbers[name] = float(value)
    if kind == "crac" and metrics.get("status") not in ("RUNNING", "STANDBY"):
        return None, ("MISSING_OR_INVALID_STATUS", "missing")
    return numbers, None


def _decode_record(document, devices, racks, thresholds):
    raw, payload, failure = _parse_payload(document)
    source_id = str(document["_id"])
    if failure:
        return None, RejectionRecord(source_id, None, None, raw, failure, "malformed"), raw
    device_id = payload.get("device_id")
    instant = _parse_timestamp(payload.get("timestamp"))
    safe_device_id = device_id if isinstance(device_id, str) else None

    def reject(reason, category):
        return None, RejectionRecord(source_id, safe_device_id, instant, raw, reason, category), raw

    kind, rack_id, failure = _validate_identity(payload, document, devices, racks, instant)
    if failure:
        return reject(*failure)
    numbers, failure = _validate_metrics(payload, kind, thresholds)
    if failure:
        return reject(*failure)
    return {"source_id": source_id, "device_id": device_id, "kind": kind,
            "rack_id": rack_id, "timestamp": instant, **numbers}, None, raw


def decode_record(document, devices, racks, thresholds):
    """Return a validated fact or rejection; preserve the public two-value result."""
    row, rejection, _ = _decode_record(document, devices, racks, thresholds)
    return row, rejection


def counter_resets(frame):
    """Mask of server samples whose cumulative uptime_s restarted (zero, or below the previous sample)."""
    servers = frame.loc[frame["kind"] == "server"].sort_values(["device_id", "timestamp", "source_id"])
    if servers.empty:
        return frame.index.isin([])
    previous = servers.groupby("device_id")["uptime_s"].shift()
    return frame.index.isin(servers.index[(servers["uptime_s"] == 0) | (servers["uptime_s"] < previous)])


def prepare(documents, devices, racks, thresholds, start, end):
    valid, rejected = [], []
    raw_by_id = {}
    for document in documents:
        row, rejection, raw = _decode_record(document, devices, racks, thresholds)
        if rejection:
            rejected.append(rejection)
        elif start <= row["timestamp"] < end:
            valid.append(row)
            raw_by_id[row["source_id"]] = raw
    if not valid:
        return pd.DataFrame(), rejected
    frame = pd.DataFrame(valid).sort_values("source_id")
    duplicates = frame.duplicated(subset=["device_id", "timestamp"], keep="first")
    for row in frame.loc[duplicates].itertuples():
        rejected.append(RejectionRecord(row.source_id, row.device_id, row.timestamp,
                                        raw_by_id[row.source_id], "DUPLICATE_DEVICE_TIMESTAMP", "duplicate"))
    frame = frame.loc[~duplicates]
    resets = counter_resets(frame)
    for row in frame.loc[resets].itertuples():
        rejected.append(RejectionRecord(row.source_id, row.device_id, row.timestamp,
                                        raw_by_id[row.source_id], "COUNTER_RESET", "counter_reset"))
    return frame.loc[~resets].copy(), rejected


def sync_dimensions(cur, racks, devices, hour):
    cur.executemany("""INSERT INTO dim_rack (rack_id,room_name,max_u_capacity,target_temp_c,rated_power_kw)
        VALUES (%s,%s,%s,%s,%s) ON CONFLICT (rack_id) DO UPDATE SET
        room_name=EXCLUDED.room_name, max_u_capacity=EXCLUDED.max_u_capacity,
        target_temp_c=EXCLUDED.target_temp_c, rated_power_kw=EXCLUDED.rated_power_kw""",
        [(r["rack_id"], r["room_name"], r["max_u_capacity"], r["target_temp_c"], r["rated_power_kw"])
         for r in racks.values()])
    cur.execute("SELECT rack_id,rack_key FROM dim_rack")
    rack_keys = dict(cur.fetchall())
    cur.executemany("""INSERT INTO dim_device
        (device_id, device_type, rack_key, room_name, model_name, u_position, rated_power_kw)
        VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (device_id) DO UPDATE SET
        device_type=EXCLUDED.device_type,rack_key=EXCLUDED.rack_key,room_name=EXCLUDED.room_name,
        model_name=EXCLUDED.model_name,u_position=EXCLUDED.u_position,rated_power_kw=EXCLUDED.rated_power_kw""", [
        (d["device_id"], d["device_type"], rack_keys.get(d["rack_id"]),
         d["room_id"], d["model_name"], d["u_position"], d["rated_power_kw"])
        for d in devices.values()])
    cur.execute("SELECT device_id,device_key FROM dim_device")
    device_keys = dict(cur.fetchall())
    cur.execute("""INSERT INTO dim_time (full_timestamp,year,month,day,hour,day_of_week,is_weekend)
        VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (full_timestamp) DO NOTHING""",
        (hour,hour.year,hour.month,hour.day,hour.hour,hour.isoweekday(),hour.weekday()>=5))
    cur.execute("SELECT time_key FROM dim_time WHERE full_timestamp=%s", (hour,))
    return rack_keys, device_keys, cur.fetchone()[0]


def load_hour(conn, hour, frame, rejected, racks, devices):
    with conn.transaction():
        with conn.cursor() as cur:
            rack_keys, device_keys, time_key = sync_dimensions(cur, racks, devices, hour)
            if rejected:
                cur.executemany("""INSERT INTO quarantine_invalid_metrics
                    (source_id,device_id,"timestamp",raw_payload,failure_reason,error_category)
                    VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (source_id) WHERE source_id IS NOT NULL DO NOTHING""",
                    [astuple(record) for record in rejected])
            cur.execute("DELETE FROM fact_server_metrics WHERE time_key=%s", (time_key,))
            if frame.empty:
                cur.execute("DELETE FROM fact_facility_power_hourly WHERE time_key=%s", (time_key,))
                return
            servers = frame.loc[frame["kind"] == "server"].copy()
            if not servers.empty:
                servers["minute"] = pd.to_datetime(servers["timestamp"], utc=True).dt.floor("min")
                servers["delta_t"] = servers["outlet_temp_c"] - servers["inlet_temp_c"]
                groups = servers.groupby(["device_id", "rack_id", "minute"], as_index=False).agg(
                    avg_cpu_pct=("cpu_pct", "mean"), avg_mem_pct=("mem_pct", "mean"),
                    avg_inlet_temp_c=("inlet_temp_c", "mean"),
                    avg_outlet_temp_c=("outlet_temp_c", "mean"), avg_fan_rpm=("fan_rpm", "mean"),
                    max_delta_t=("delta_t", "max"))
                with cur.copy("""COPY fact_server_metrics
                    (device_key,rack_key,time_key,minute_timestamp,avg_cpu_pct,avg_mem_pct,
                     avg_inlet_temp_c,avg_outlet_temp_c,avg_fan_rpm,is_hotspot) FROM STDIN""") as copy:
                    for row in groups.itertuples():
                        copy.write_row((device_keys[row.device_id], rack_keys[row.rack_id], time_key,
                                        row.minute.to_pydatetime(), row.avg_cpu_pct, row.avg_mem_pct,
                                        row.avg_inlet_temp_c, row.avg_outlet_temp_c, row.avg_fan_rpm,
                                        bool(row.avg_inlet_temp_c > HOTSPOT_INLET_C or row.max_delta_t > HOTSPOT_DELTA_T_C)))
            power = frame.loc[frame["kind"].isin(["pdu", "crac"])]
            hourly = power.groupby(["kind", "device_id"])["power_kw"].mean() if not power.empty else None
            expected = {kind: sum(d["device_type"] == kind for d in devices.values()) for kind in ("pdu", "crac")}
            if hourly is not None and all(sum(k == kind for k, _ in hourly.index) == expected[kind]
                                              for kind in expected):
                it_kwh = float(hourly.loc["pdu"].sum())
                cooling_kwh = float(hourly.loc["crac"].sum())
                if it_kwh <= 0:
                    log.warning("skipping facility power fact for hour=%s: non-positive it_kwh=%s",
                                hour.isoformat(), it_kwh)
                    cur.execute("DELETE FROM fact_facility_power_hourly WHERE time_key=%s", (time_key,))
                else:
                    facility_kwh = FACILITY_OVERHEAD_FACTOR * (it_kwh + cooling_kwh)
                    cur.execute("""INSERT INTO fact_facility_power_hourly
                        (time_key,total_it_power_kwh,total_cooling_power_kwh,total_facility_power_kwh,pue_ratio)
                        VALUES (%s,%s,%s,%s,%s) ON CONFLICT (time_key) DO UPDATE SET
                        total_it_power_kwh=EXCLUDED.total_it_power_kwh,
                        total_cooling_power_kwh=EXCLUDED.total_cooling_power_kwh,
                        total_facility_power_kwh=EXCLUDED.total_facility_power_kwh,pue_ratio=EXCLUDED.pue_ratio""",
                        (time_key,it_kwh,cooling_kwh,facility_kwh,facility_kwh/it_kwh))
            else:
                cur.execute("DELETE FROM fact_facility_power_hourly WHERE time_key=%s", (time_key,))


def run_hour(start, end):
    start = pd.Timestamp(start).tz_convert("UTC").to_pydatetime()
    end = pd.Timestamp(end).tz_convert("UTC").to_pydatetime()
    if end - start != timedelta(hours=1) or start != start.replace(minute=0,second=0,microsecond=0):
        raise ValueError("expected one aligned UTC hour [start,end)")
    racks, devices, thresholds = master_data()
    with MongoClient(os.environ["MONGO_URI"]) as mongo:
        collection = mongo[os.environ.get("MONGO_DB", "raw_documents")]["raw_telemetry"]
        records = list(collection.find({"$or": [
            {"event_timestamp": {"$gte": start, "$lt": end}},
            {"event_timestamp": None, "arrival_timestamp": {"$gte": start, "$lt": end + timedelta(minutes=5)}}
        ]}))
    frame, rejected = prepare(records, devices, racks, thresholds, start, end)
    with psycopg.connect(os.environ["POSTGRES_DSN"], autocommit=True) as conn:
        load_hour(conn, start, frame, rejected, racks, devices)
    log.info("hour=%s raw=%d valid=%d quarantine=%d", start.isoformat(), len(records), len(frame), len(rejected))


def bootstrap_window():
    with psycopg.connect(os.environ["POSTGRES_DSN"], autocommit=True) as conn:
        row = conn.execute("SELECT window_start, window_end FROM bootstrap_window").fetchone()
    if row is None:
        raise RuntimeError("bootstrap_window is empty: run the backfill before etl-bootstrap")
    return row


def bootstrap():
    # Backfill from ticket 04 predates event_timestamp; migrate its stable _id suffix once.
    with MongoClient(os.environ["MONGO_URI"]) as mongo:
        collection = mongo[os.environ.get("MONGO_DB", "raw_documents")]["raw_telemetry"]
        collection.create_index("event_timestamp")
        collection.update_many({"source": "backfill", "event_timestamp": {"$exists": False}}, [{"$set": {
            "event_timestamp": {"$dateFromString": {"dateString": {"$substrBytes": ["$_id", {"$subtract": [{"$strLenBytes": "$_id"}, 20]}, 20]}}}
        }}])
    start, end = bootstrap_window()
    hours = int((end - start) / timedelta(hours=1))
    for i in range(hours):
        hour = start + timedelta(hours=i)
        run_hour(hour, hour + timedelta(hours=1))
        if (i+1) % 24 == 0:
            log.info("bootstrap %d/%d days", (i+1)//24, hours//24)


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO)
    if len(sys.argv) == 2 and sys.argv[1] == "bootstrap":
        bootstrap()
    elif len(sys.argv) == 3:
        run_hour(datetime.fromisoformat(sys.argv[1]), datetime.fromisoformat(sys.argv[2]))
    else:
        raise SystemExit("usage: python -m etl.pipeline bootstrap | START_UTC END_UTC")
