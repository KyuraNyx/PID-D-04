import random
import re
from datetime import datetime, timedelta, timezone

from simulator.generator import build_fleet, make_payload

NOW = datetime(2026, 11, 18, 13, 30, 0, tzinfo=timezone.utc)
ISO_UTC = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


def test_fleet_has_16_servers_4_pdus_2_cracs():
    fleet = build_fleet()
    by_type = {}
    for d in fleet:
        by_type.setdefault(d.device_type, []).append(d.device_id)
    assert len(fleet) == 22
    assert len(by_type["server"]) == 16
    assert len(by_type["pdu"]) == 4
    assert by_type["crac"] == ["crac-01", "crac-02"]
    assert by_type["server"][0] == "srv-r01-01"
    assert by_type["server"][-1] == "srv-r04-04"
    assert by_type["pdu"] == ["pdu-r01", "pdu-r02", "pdu-r03", "pdu-r04"]


def test_topics_follow_hierarchy():
    topics = {d.device_id: d.topic for d in build_fleet()}
    assert topics["srv-r02-03"] == "datacenter/rack/RACK-02/server/srv-r02-03"
    assert topics["pdu-r04"] == "datacenter/rack/RACK-04/pdu/pdu-r04"
    assert topics["crac-01"] == "datacenter/facility/crac/crac-01"


def test_server_payload_matches_spec_schema():
    dev = next(d for d in build_fleet() if d.device_id == "srv-r01-01")
    p = make_payload(dev, NOW, random.Random(1))
    assert set(p) == {"device_id", "rack_id", "device_type", "timestamp", "metrics"}
    assert p["device_id"] == "srv-r01-01"
    assert p["rack_id"] == "RACK-01"
    assert p["device_type"] == "server"
    assert p["timestamp"] == "2026-11-18T13:30:00Z"
    assert set(p["metrics"]) == {"cpu_pct", "mem_pct", "inlet_temp_c", "outlet_temp_c", "fan_rpm", "uptime_s"}


def test_pdu_and_crac_payload_schema():
    fleet = {d.device_id: d for d in build_fleet()}
    pdu = make_payload(fleet["pdu-r01"], NOW, random.Random(1))
    assert pdu["rack_id"] == "RACK-01" and "room_id" not in pdu
    assert set(pdu["metrics"]) == {"power_kw", "current_a", "voltage_v"}
    crac = make_payload(fleet["crac-02"], NOW, random.Random(1))
    assert crac["room_id"] == "ROOM-MAIN" and "rack_id" not in crac
    assert set(crac["metrics"]) == {"supply_temp_c", "power_kw", "status"}
    assert crac["metrics"]["status"] == "RUNNING"


def test_timestamp_is_iso8601_utc_for_any_tz_input():
    from datetime import timedelta

    wib = timezone(timedelta(hours=7))
    dev = build_fleet()[0]
    p = make_payload(dev, datetime(2026, 11, 18, 20, 30, 0, 123456, tzinfo=wib), random.Random(1))
    assert ISO_UTC.match(p["timestamp"])
    assert p["timestamp"] == "2026-11-18T13:30:00Z"


def test_clean_values_stay_within_spec_normal_ranges():
    rng = random.Random(7)
    for d in build_fleet():
        for _ in range(500):
            m = make_payload(d, NOW, rng)["metrics"]
            if d.device_type == "server":
                assert 0 <= m["cpu_pct"] <= 100 and 0 <= m["mem_pct"] <= 100
                # RACK-02 is the HPC rack: surges may exceed ASHRAE 27 C but stay <= 30 C.
                max_inlet = 30.0 if d.rack_id == "RACK-02" else 24.0
                assert 18.0 <= m["inlet_temp_c"] <= max_inlet
                assert 30.0 <= m["outlet_temp_c"] <= 40.0
                assert 3000 <= m["fan_rpm"] <= 6000
                # Clean data must never trip the hotspot rule (Delta-T > 20).
                assert m["outlet_temp_c"] - m["inlet_temp_c"] <= 20.0
            elif d.device_type == "pdu":
                assert 3.5 <= m["power_kw"] <= 5.0
                assert 14.5 <= m["current_a"] <= 22.8
                assert 220.0 <= m["voltage_v"] <= 240.0
            else:
                assert 16.0 <= m["supply_temp_c"] <= 20.0
                assert 1.5 <= m["power_kw"] <= 2.5


def test_uptime_counter_is_cumulative_and_never_resets_in_clean_data():
    dev = next(d for d in build_fleet() if d.device_id == "srv-r01-01")
    rng = random.Random(5)
    samples = [make_payload(dev, NOW + timedelta(seconds=10 * i), rng)["metrics"]["uptime_s"] for i in range(20)]
    assert samples[0] > 0
    assert all(b - a == 10 for a, b in zip(samples, samples[1:]))


def test_facility_pue_stays_within_expected_band_for_any_clean_hour():
    fleet = build_fleet()
    rng = random.Random(9)
    for _ in range(300):
        power = {"pdu": 0.0, "crac": 0.0}
        for d in fleet:
            if d.device_type in power:
                power[d.device_type] += make_payload(d, NOW, rng)["metrics"]["power_kw"]
        pue = 1.10 * (power["pdu"] + power["crac"]) / power["pdu"]
        assert 1.26 <= pue <= 1.50, pue  # analytic bounds: 1.265 .. 1.493


def test_hpc_rack_surges_above_ashrae_only_in_surge_blocks():
    fleet = {d.device_id: d for d in build_fleet()}
    surge = datetime(2026, 11, 18, 13, 20, 0, tzinfo=timezone.utc)  # epoch//300 % 10 == 0
    calm = datetime(2026, 11, 18, 13, 25, 0, tzinfo=timezone.utc)
    rng = random.Random(3)
    for _ in range(50):
        hot = make_payload(fleet["srv-r02-01"], surge, rng)["metrics"]
        assert 27.5 <= hot["inlet_temp_c"] <= 29.5 and hot["cpu_pct"] > 85.0
        assert make_payload(fleet["srv-r02-01"], calm, rng)["metrics"]["inlet_temp_c"] <= 24.0
        assert make_payload(fleet["srv-r01-01"], surge, rng)["metrics"]["inlet_temp_c"] <= 24.0


def _pearson(xs: list[float], ys: list[float]) -> float:
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    sx = sum((x - mx) ** 2 for x in xs) ** 0.5
    sy = sum((y - my) ** 2 for y in ys) ** 0.5
    return cov / (sx * sy)


def test_cpu_correlates_positively_with_temperature_and_pdu_power():
    fleet = build_fleet()
    rng = random.Random(42)
    start = datetime(2026, 11, 18, 0, 0, tzinfo=timezone.utc)
    cpus, inlets, outlets = [], [], []
    hourly_cpu, hourly_pdu_kw = [], []
    for hour in range(168):
        ts = start + timedelta(hours=hour)
        hour_cpus = []
        hour_pdus = []
        for dev in fleet:
            m = make_payload(dev, ts, rng)["metrics"]
            if dev.device_type == "server":
                cpus.append(m["cpu_pct"])
                inlets.append(m["inlet_temp_c"])
                outlets.append(m["outlet_temp_c"])
                hour_cpus.append(m["cpu_pct"])
            elif dev.device_type == "pdu":
                hour_pdus.append(m["power_kw"])
        hourly_cpu.append(sum(hour_cpus) / len(hour_cpus))
        hourly_pdu_kw.append(sum(hour_pdus))
    assert _pearson(cpus, outlets) > 0.6
    assert _pearson(cpus, inlets) > 0.6
    assert _pearson(hourly_cpu, hourly_pdu_kw) > 0.6
