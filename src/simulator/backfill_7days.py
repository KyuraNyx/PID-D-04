"""Seed seven complete UTC days (168 hours) of raw telemetry and minute/hour warehouse facts.

Run as a one-shot bootstrap after schema-init. The window is the 168 hours before the current
UTC hour (or starts at BACKFILL_START_ISO). Replays use absolute-time Mongo coordinates, per-hour
seeds and natural-grain uniqueness in PostgreSQL; they never duplicate facts.
"""
import json
import logging
import os
import random
from datetime import datetime, timedelta, timezone

import psycopg
from bson.binary import Binary
from pymongo import MongoClient, UpdateOne

from constants import FACILITY_OVERHEAD_FACTOR, HOTSPOT_DELTA_T_C, HOTSPOT_INLET_C, TOPIC_MAP
from simulator.generator import ROOM_ID, build_fleet, make_payload

log = logging.getLogger("backfill")
HOURS = 7 * 24
FLEET = build_fleet()


def resolve_window(now, start_iso=""):
    """Aligned UTC [start, end) of HOURS hours; never reaches into the running hour."""
    current_hour = now.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    if start_iso:
        start = datetime.fromisoformat(start_iso)
        if start.tzinfo is None:
            raise ValueError("BACKFILL_START_ISO must carry a timezone")
        start = start.astimezone(timezone.utc)
        if start != start.replace(minute=0, second=0, microsecond=0):
            raise ValueError("BACKFILL_START_ISO must be aligned to a UTC hour")
    else:
        start = current_hour - timedelta(hours=HOURS)
    end = start + timedelta(hours=HOURS)
    if end > current_hour:
        raise ValueError(f"backfill window ends {end.isoformat()}, after current hour {current_hour.isoformat()}")
    return start, end


def synthetic_offset(instant, device_index):
    """Kafka-style offset from absolute time, so differently placed windows never share a coordinate."""
    return int(instant.timestamp()) // 60 * len(FLEET) + device_index


def seed_dimensions(conn, start):
    racks = sorted({device.rack_id for device in FLEET if device.rack_id})
    with conn.transaction():
        with conn.cursor() as cur:
            cur.executemany("""INSERT INTO dim_rack
                (rack_id, room_name, max_u_capacity, target_temp_c, rated_power_kw)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT (rack_id) DO NOTHING""",
                [(rack, ROOM_ID, 42, 24.0, 25.0) for rack in racks])
            cur.execute("SELECT rack_key, rack_id FROM dim_rack")
            rack_keys = {rack: key for key, rack in cur}
            cur.executemany("""INSERT INTO dim_device
                (device_id, device_type, rack_key, room_name, model_name, u_position, rated_power_kw)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (device_id) DO NOTHING""", [
                (device.device_id, device.device_type,
                 rack_keys[device.rack_id] if device.rack_id else None,
                 device.room_id, f"simulated-{device.device_type}",
                 int(device.device_id[-2:]) if device.device_type == "server" else None,
                 {"server": 0.5, "pdu": 6.0, "crac": 3.0}[device.device_type])
                for device in FLEET
            ])
            cur.execute("SELECT device_key, device_id FROM dim_device")
            device_keys = {device: key for key, device in cur}
            cur.executemany("""INSERT INTO dim_time
                (full_timestamp, year, month, day, hour, day_of_week, is_weekend)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (full_timestamp) DO NOTHING""", [
                (hour, hour.year, hour.month, hour.day, hour.hour,
                 hour.isoweekday(), hour.weekday() >= 5)
                for hour in (start + timedelta(hours=i) for i in range(HOURS))
            ])
            cur.execute("SELECT time_key, full_timestamp FROM dim_time WHERE full_timestamp >= %s AND full_timestamp < %s",
                        (start, start + timedelta(hours=HOURS)))
            time_keys = {hour: key for key, hour in cur}
    return rack_keys, device_keys, time_keys


def archive_hour(collection, records):
    # Preserve existing sensor readings across reruns and simulator model changes.
    result = collection.bulk_write([
        UpdateOne({"_id": r["_id"]}, {"$setOnInsert": r}, upsert=True) for r in records
    ], ordered=False)
    return result.upserted_count


def backfill_hour(conn, collection, hour, rack_keys, device_keys, time_keys):
    rng = random.Random(int(hour.timestamp()))  # per-hour seed: a rerun regenerates identical data
    raw = []
    server_rows = []
    it_power_kw_minutes = cooling_power_kw_minutes = 0.0
    time_key = time_keys[hour]
    for minute in range(60):
        instant = hour + timedelta(minutes=minute)
        for device_index, device in enumerate(FLEET):
            # Busy working hours (08-17 UTC): HPC rack surges in ~1/3 of 5-minute blocks.
            surge_every = 3 if 8 <= hour.hour < 17 else 10
            payload = make_payload(device, instant, rng, surge_every)
            encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            topic = TOPIC_MAP[device.device_type]
            raw.append({
                "_id": f"backfill:{device.device_id}:{payload['timestamp']}",
                "source": "backfill", "topic": topic, "partition": -1,
                "offset": synthetic_offset(instant, device_index),
                "key": Binary(device.device_id.encode()), "payload": Binary(encoded),
                "arrival_timestamp": datetime.now(timezone.utc),
                "event_timestamp": instant,
            })
            metrics = payload["metrics"]
            if device.device_type == "server":
                server_rows.append((
                    device_keys[device.device_id], rack_keys[device.rack_id], time_key, instant,
                    metrics["cpu_pct"], metrics["mem_pct"], metrics["inlet_temp_c"],
                    metrics["outlet_temp_c"], metrics["fan_rpm"],
                    metrics["inlet_temp_c"] > HOTSPOT_INLET_C or metrics["outlet_temp_c"] - metrics["inlet_temp_c"] > HOTSPOT_DELTA_T_C,
                ))
            elif device.device_type == "pdu":
                it_power_kw_minutes += metrics["power_kw"]
            else:
                cooling_power_kw_minutes += metrics["power_kw"]
    # A pre-existing hour must be rebuilt from preserved Mongo raw, not the current generator.
    # etl-bootstrap reconciles both complete and partially seeded hours after backfill.
    new_records = archive_hour(collection, raw)
    if new_records != len(raw):
        return
    it_kwh = it_power_kw_minutes / 60
    cooling_kwh = cooling_power_kw_minutes / 60
    facility_kwh = FACILITY_OVERHEAD_FACTOR * (it_kwh + cooling_kwh)
    with conn.transaction():
        with conn.cursor() as cur:
            with cur.copy("""COPY backfill_server_stage
                (device_key, rack_key, time_key, minute_timestamp, avg_cpu_pct, avg_mem_pct,
                 avg_inlet_temp_c, avg_outlet_temp_c, avg_fan_rpm, is_hotspot) FROM STDIN""") as copy:
                for row in server_rows:
                    copy.write_row(row)
            cur.execute("""INSERT INTO fact_server_metrics
                (device_key, rack_key, time_key, minute_timestamp, avg_cpu_pct, avg_mem_pct,
                 avg_inlet_temp_c, avg_outlet_temp_c, avg_fan_rpm, is_hotspot)
                SELECT device_key, rack_key, time_key, minute_timestamp, avg_cpu_pct, avg_mem_pct,
                       avg_inlet_temp_c, avg_outlet_temp_c, avg_fan_rpm, is_hotspot
                FROM backfill_server_stage ON CONFLICT (device_key, minute_timestamp) DO UPDATE SET
                    rack_key = EXCLUDED.rack_key, time_key = EXCLUDED.time_key,
                    avg_cpu_pct = EXCLUDED.avg_cpu_pct, avg_mem_pct = EXCLUDED.avg_mem_pct,
                    avg_inlet_temp_c = EXCLUDED.avg_inlet_temp_c,
                    avg_outlet_temp_c = EXCLUDED.avg_outlet_temp_c,
                    avg_fan_rpm = EXCLUDED.avg_fan_rpm, is_hotspot = EXCLUDED.is_hotspot""")
            cur.execute("""INSERT INTO fact_facility_power_hourly
                (time_key, total_it_power_kwh, total_cooling_power_kwh, total_facility_power_kwh, pue_ratio)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT (time_key) DO UPDATE SET
                    total_it_power_kwh = EXCLUDED.total_it_power_kwh,
                    total_cooling_power_kwh = EXCLUDED.total_cooling_power_kwh,
                    total_facility_power_kwh = EXCLUDED.total_facility_power_kwh,
                    pue_ratio = EXCLUDED.pue_ratio""",
                (time_key, it_kwh, cooling_kwh, facility_kwh, facility_kwh / it_kwh))


def record_window(conn, start, end):
    # Written last: etl-bootstrap reads it to process exactly the hours that were seeded.
    conn.execute("""INSERT INTO bootstrap_window (singleton, window_start, window_end)
        VALUES (true, %s, %s) ON CONFLICT (singleton) DO UPDATE SET
        window_start = EXCLUDED.window_start, window_end = EXCLUDED.window_end, completed_at = now()""",
                 (start, end))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    start, end = resolve_window(datetime.now(timezone.utc), os.environ.get("BACKFILL_START_ISO", ""))
    log.info("backfill window [%s, %s)", start.isoformat(), end.isoformat())
    mongo = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10000)
    collection = mongo[os.environ.get("MONGO_DB", "raw_documents")]["raw_telemetry"]
    collection.create_index("event_timestamp")
    with psycopg.connect(os.environ["POSTGRES_DSN"], autocommit=True) as conn:
        rack_keys, device_keys, time_keys = seed_dimensions(conn, start)
        conn.execute("""CREATE TEMP TABLE backfill_server_stage (
            device_key bigint, rack_key bigint, time_key bigint, minute_timestamp timestamptz,
            avg_cpu_pct double precision, avg_mem_pct double precision,
            avg_inlet_temp_c double precision, avg_outlet_temp_c double precision,
            avg_fan_rpm double precision, is_hotspot boolean
        ) ON COMMIT DELETE ROWS""")
        for i in range(HOURS):
            backfill_hour(conn, collection, start + timedelta(hours=i), rack_keys, device_keys, time_keys)
            if (i + 1) % 24 == 0:
                log.info("completed %d/%d days", (i + 1) // 24, HOURS // 24)
        record_window(conn, start, end)
    mongo.close()
    log.info("completed %d minutes x %d devices", HOURS * 60, len(FLEET))


if __name__ == "__main__":
    main()
