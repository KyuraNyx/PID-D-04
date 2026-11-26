import copy
import json
import random
from datetime import datetime, timedelta, timezone

import pytest

from simulator.generator import build_fleet, make_payload
from simulator.injector import Injector

NOW = datetime(2026, 11, 18, 13, 30, 0, tzinfo=timezone.utc)
SERVER = next(d for d in build_fleet() if d.device_id == "srv-r01-01")

# Independent physical limits (spec "Injection Types"), deliberately not imported from the code.
LIMITS = {
    "cpu_pct": (0, 100), "mem_pct": (0, 100),
    "inlet_temp_c": (0, 60), "outlet_temp_c": (0, 80), "fan_rpm": (0, 20000),
    "power_kw": (0, 50), "current_a": (0, 200), "voltage_v": (100, 300),
    "supply_temp_c": (0, 40),
}


def clean(seed=1, device=SERVER):
    return make_payload(device, NOW, random.Random(seed))


def out_of_range(payload):
    return any(
        v is not None and not (LIMITS[k][0] <= v <= LIMITS[k][1])
        for k, v in payload["metrics"].items()
        if k in LIMITS
    )


def only(kind, rate=1.0, seed=3):
    return Injector(rate, random.Random(seed), weights={kind: 1.0})


def test_rate_zero_passes_payload_through_untouched_and_logs_nothing():
    inj = Injector(0.0, random.Random(1))
    p = clean()
    out = inj.process(copy.deepcopy(p), NOW)
    assert [e.payload for e in out] == [p]
    assert out[0].delay_s == 0
    assert inj.events == []


def test_out_of_range_injection_corrupts_one_metric_beyond_physical_limits():
    inj = only("out_of_range")
    p = clean()
    out = inj.process(copy.deepcopy(p), NOW)
    assert len(out) == 1
    assert out_of_range(out[0].payload)
    changed = [k for k in p["metrics"] if out[0].payload["metrics"][k] != p["metrics"][k]]
    assert len(changed) == 1
    ev = inj.events[0]
    assert ev["injection_type"] == "out_of_range"
    assert ev["device_id"] == "srv-r01-01"
    assert ev["timestamp"] == p["timestamp"]
    assert ev["parameters"]["metric"] == changed[0]
    assert ev["parameters"]["original_value"] == p["metrics"][changed[0]]
    assert ev["parameters"]["injected_value"] == out[0].payload["metrics"][changed[0]]


def test_live_payload_never_carries_debug_flags():
    clean_keys = set(clean())
    for kind in ("out_of_range", "missing", "duplicate", "inconsistent_unit", "counter_reset"):
        for e in only(kind).process(clean(), NOW):
            # "units" is sender metadata a real device could send; it never says the record is dirty.
            assert set(e.payload) <= clean_keys | {"units"}
            assert set(e.payload["metrics"]) <= set(clean()["metrics"])


def test_inconsistent_unit_converts_one_metric_and_declares_the_unit():
    seen = set()
    for device in build_fleet():
        for seed in range(10):
            inj = only("inconsistent_unit", seed=seed)
            p = clean(device=device)
            out = inj.process(copy.deepcopy(p), NOW)
            assert len(out) == 1
            ev = inj.events[0]
            metric, unit = ev["parameters"]["metric"], ev["parameters"]["unit"]
            assert out[0].payload["units"] == {metric: unit}
            changed = [k for k in p["metrics"] if out[0].payload["metrics"][k] != p["metrics"][k]]
            assert changed == [metric]
            original = p["metrics"][metric]
            expected = round(original * 9 / 5 + 32, 1) if unit == "degF" else round(original * 1000, 1)
            assert out[0].payload["metrics"][metric] == expected
            seen.add(unit)
    assert seen == {"degF", "W"}


def test_counter_reset_zeroes_uptime_and_skips_devices_without_the_counter():
    inj = only("counter_reset")
    p = clean()
    out = inj.process(copy.deepcopy(p), NOW)
    assert p["metrics"]["uptime_s"] > 0
    assert out[0].payload["metrics"]["uptime_s"] == 0
    assert {k: v for k, v in out[0].payload["metrics"].items() if k != "uptime_s"} == \
        {k: v for k, v in p["metrics"].items() if k != "uptime_s"}
    assert inj.events[0]["parameters"] == {"metric": "uptime_s", "original_value": p["metrics"]["uptime_s"], "injected_value": 0}

    pdu = next(d for d in build_fleet() if d.device_type == "pdu")
    inj = only("counter_reset")
    untouched = clean(device=pdu)
    assert [e.payload for e in inj.process(copy.deepcopy(untouched), NOW)] == [untouched]
    assert inj.events == []


def test_injection_never_mutates_the_payload_passed_in():
    for kind in ("out_of_range", "missing", "duplicate", "inconsistent_unit", "counter_reset"):
        p = clean()
        snapshot = copy.deepcopy(p)
        only(kind).process(p, NOW)
        assert p == snapshot, kind


def test_missing_injection_nulls_or_drops_exactly_one_metric():
    seen = set()
    for seed in range(40):
        inj = only("missing", seed=seed)
        p = clean()
        out = inj.process(copy.deepcopy(p), NOW)
        assert len(out) == 1
        m = out[0].payload["metrics"]
        broken = [k for k in p["metrics"] if m.get(k) is None]
        assert len(broken) == 1
        mode = inj.events[0]["parameters"]["mode"]
        assert (broken[0] in m) == (mode == "null")
        assert inj.events[0]["parameters"]["metric"] == broken[0]
        seen.add(mode)
    assert seen == {"null", "dropped"}


def test_duplicate_injection_resends_identical_payload_within_one_second():
    inj = only("duplicate")
    p = clean()
    out = inj.process(copy.deepcopy(p), NOW)
    assert len(out) == 2
    assert out[0].payload == out[1].payload == p
    assert out[0].delay_s == 0
    assert 0 < out[1].delay_s < 1
    ev = inj.events[0]
    assert ev["injection_type"] == "duplicate"
    assert ev["parameters"]["delay_s"] == out[1].delay_s


def test_ground_truth_file_matches_anomalies_actually_present_in_the_stream(tmp_path):
    fleet = build_fleet()
    rng = random.Random(11)
    inj = Injector(0.05, random.Random(12))
    schema = {d.device_type: set(make_payload(d, NOW, rng)["metrics"]) for d in fleet}
    stream, total = [], 0
    for i in range(150):
        now = NOW + timedelta(seconds=i)
        for d in fleet:
            total += 1
            stream.extend(e.payload for e in inj.process(make_payload(d, now, rng), now))

    seen, dups, oor, miss, unit, reset = set(), 0, 0, 0, 0, 0
    for p in stream:
        key = (p["device_id"], p["timestamp"])
        if key in seen:
            dups += 1
            continue
        seen.add(key)
        if set(p["metrics"]) != schema[p["device_type"]] or None in p["metrics"].values():
            miss += 1
        elif "units" in p:
            unit += 1
        elif p["metrics"].get("uptime_s") == 0:
            reset += 1
        elif out_of_range(p):
            oor += 1

    path = tmp_path / "dirty_injection_ground_truth.json"
    inj.write_ground_truth(path, total_messages=total)
    gt = json.loads(path.read_text())
    assert gt["dirty_rate"] == 0.05
    assert gt["total_messages"] == total == 3300
    assert gt["counts"] == {"out_of_range": oor, "missing": miss, "duplicate": dups,
                            "inconsistent_unit": unit, "counter_reset": reset}
    assert len(gt["events"]) == oor + miss + dups + unit + reset
    assert 0.03 < len(gt["events"]) / total < 0.07
    assert {"injection_type", "device_id", "timestamp", "injected_at", "parameters"} <= set(gt["events"][0])


def test_ground_truth_survives_simulator_restart(tmp_path):
    path = tmp_path / "gt.json"
    first = only("duplicate")
    first.process(clean(), NOW)
    first.write_ground_truth(path, total_messages=10)

    second = only("out_of_range")
    total = second.resume_from(path)
    second.process(clean(2), NOW)
    second.write_ground_truth(path, total_messages=total + 5)

    gt = json.loads(path.read_text())
    assert gt["total_messages"] == 15
    assert gt["counts"] == {"out_of_range": 1, "missing": 0, "duplicate": 1, "inconsistent_unit": 0, "counter_reset": 0}
    assert len(gt["events"]) == 2


def test_resume_without_existing_file_starts_empty(tmp_path):
    assert only("missing").resume_from(tmp_path / "nope.json") == 0


def test_unknown_weight_key_is_rejected_at_construction():
    with pytest.raises(ValueError, match="dup"):
        Injector(0.1, random.Random(1), weights={"dup": 1.0})
