"""Quarantine behaviour of the ETL validators, driven only through decode_record/prepare."""
import copy
import json
import random
from datetime import datetime, timedelta, timezone

import pytest

from etl.pipeline import prepare
from simulator.generator import build_fleet, make_payload
from simulator.injector import Injector

START = datetime(2026, 11, 18, 13, tzinfo=timezone.utc)
END = START + timedelta(hours=1)
FLEET = build_fleet()
DEVICES = {d.device_id: {"device_id": d.device_id, "device_type": d.device_type,
                         "rack_id": d.rack_id, "room_id": d.room_id} for d in FLEET}
RACKS = {d.rack_id: {"rack_id": d.rack_id} for d in FLEET if d.rack_id}
TOPICS = {"server": "telemetry.servers", "pdu": "telemetry.pdus", "crac": "telemetry.cracs"}
# Critical (physically valid) bounds, mirroring master_thresholds.
CRITICAL = {
    ("server", "cpu_pct"): (0, 100), ("server", "mem_pct"): (0, 100),
    ("server", "inlet_temp_c"): (0, 60), ("server", "outlet_temp_c"): (0, 80),
    ("server", "fan_rpm"): (0, 20000), ("server", "uptime_s"): (0, 99999999),
    ("pdu", "power_kw"): (0, 50), ("pdu", "current_a"): (0, 200), ("pdu", "voltage_v"): (100, 300),
    ("crac", "supply_temp_c"): (0, 40), ("crac", "power_kw"): (0, 50),
}
THRESHOLDS = {k: {"critical_min": lo, "critical_max": hi} for k, (lo, hi) in CRITICAL.items()}
SERVER = next(d for d in FLEET if d.device_type == "server")


def document(payload, index):
    return {"_id": f"doc-{index}", "topic": TOPICS[payload["device_type"]],
            "payload": json.dumps(payload).encode()}


def run(payloads):
    docs = [document(p, i) for i, p in enumerate(payloads)]
    frame, rejected = prepare(docs, DEVICES, RACKS, THRESHOLDS, START, END)
    return frame, {(r.device_id, r.timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")): (r.failure_reason, r.error_category)
                   for r in rejected}


def server_series(seconds):
    rng = random.Random(1)
    return [make_payload(SERVER, START + timedelta(seconds=s), rng) for s in seconds]


def inject(kind, payload, seed=3):
    return Injector(1.0, random.Random(seed), weights={kind: 1.0}).process(copy.deepcopy(payload), START)[0].payload


def test_clean_fleet_is_not_quarantined():
    rng = random.Random(2)
    frame, rejected = run([make_payload(d, START + timedelta(seconds=s), rng) for d in FLEET for s in range(5)])
    assert rejected == {}
    assert len(frame) == 5 * len(FLEET)


@pytest.mark.parametrize("seed", range(12))
def test_every_unit_mismatch_is_quarantined_with_its_own_category(seed):
    rng = random.Random(seed)
    payloads = [inject("inconsistent_unit", make_payload(d, START + timedelta(seconds=seed), rng), seed)
                for d in FLEET]
    frame, rejected = run(payloads)
    assert frame.empty
    assert {category for _, category in rejected.values()} == {"inconsistent_unit"}
    assert all(reason.startswith("INCONSISTENT_UNIT:") for reason, _ in rejected.values())
    assert len(rejected) == len(FLEET)


def test_counter_reset_mid_series_flags_only_the_reset_sample():
    series = server_series(range(6))
    series[3] = inject("counter_reset", series[3])
    frame, rejected = run(series)
    assert rejected == {(SERVER.device_id, series[3]["timestamp"]): ("COUNTER_RESET", "counter_reset")}
    assert len(frame) == 5


def test_counter_reset_on_first_sample_of_the_hour_is_caught():
    series = server_series(range(4))
    series[0] = inject("counter_reset", series[0])
    _, rejected = run(series)
    assert list(rejected.values()) == [("COUNTER_RESET", "counter_reset")]


def test_genuine_reboot_counts_once_not_for_every_later_sample():
    series = server_series(range(6))
    for i in range(3, 6):  # device rebooted at sample 3 and counts up from a small value again
        series[i]["metrics"]["uptime_s"] = 100 + i
    _, rejected = run(series)
    assert [k[1] for k in rejected] == [series[3]["timestamp"]]


def test_dropped_uptime_counter_is_missing_not_silently_accepted():
    payload = server_series([0])[0]
    del payload["metrics"]["uptime_s"]
    frame, rejected = run([payload])
    assert frame.empty
    assert list(rejected.values()) == [("MISSING_METRIC:uptime_s", "missing")]


def test_load_hour_skips_facility_power_when_total_it_power_is_zero():
    import pandas as pd
    from etl.pipeline import load_hour

    executed = []

    class FakeCursor:
        def __init__(self):
            self._last_sql = ""

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=None):
            self._last_sql = sql
            executed.append(sql.strip())

        def executemany(self, sql, rows):
            executed.append(sql.strip())

        def fetchall(self):
            if "FROM dim_rack" in self._last_sql:
                return [(f"RACK-0{i}", i) for i in range(1, 5)]
            if "FROM dim_device" in self._last_sql:
                return [(d.device_id, idx) for idx, d in enumerate(FLEET, start=1)]
            return []

        def fetchone(self):
            return (1,)

    class FakeTx:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    class FakeConn:
        def transaction(self):
            return FakeTx()

        def cursor(self):
            return FakeCursor()

    rows = []
    for d in FLEET:
        if d.device_type == "pdu":
            rows.append({"source_id": d.device_id, "device_id": d.device_id, "kind": "pdu",
                         "rack_id": d.rack_id, "timestamp": START, "power_kw": 0.0})
        elif d.device_type == "crac":
            rows.append({"source_id": d.device_id, "device_id": d.device_id, "kind": "crac",
                         "rack_id": None, "timestamp": START, "power_kw": 2.0})
    frame = pd.DataFrame(rows)
    racks_meta = {r: {"rack_id": r, "room_name": "ROOM-MAIN", "max_u_capacity": 42,
                      "target_temp_c": 24.0, "rated_power_kw": 25.0} for r in RACKS}
    devices_meta = {d.device_id: {"device_id": d.device_id, "device_type": d.device_type,
                                  "rack_id": d.rack_id, "room_id": d.room_id,
                                  "model_name": "sim", "u_position": 1, "rated_power_kw": 1.0}
                    for d in FLEET}

    load_hour(FakeConn(), START, frame, [], racks_meta, devices_meta)
    assert not any("INSERT INTO fact_facility_power_hourly" in sql for sql in executed)
    assert any("DELETE FROM fact_facility_power_hourly" in sql for sql in executed)
