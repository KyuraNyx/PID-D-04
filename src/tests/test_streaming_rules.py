import random
from datetime import datetime, timedelta, timezone

import pytest

from simulator.generator import (FAN_FAULT_BLOCK_OFFSET, FAN_FAULT_EVERY_BLOCKS, FAN_FAULT_RACK,
                                 HPC_RACK, MILD_SPIKE_BLOCK_OFFSETS, MILD_SPIKE_EVERY_BLOCKS,
                                 SURGE_BLOCK_SECONDS, SURGE_EVERY_BLOCKS, build_fleet, make_payload)
from streaming.rules import HotspotWindow, hotspot_actions, hotspot_reason, is_hotspot, rolling_pue

T0 = datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc)


def window(rack, minute, inlet, delta=12.0, avg_delta=None):
    start = T0 + timedelta(minutes=minute)
    return HotspotWindow(rack, start, start + timedelta(minutes=5), inlet, delta, avg_delta)


@pytest.mark.parametrize("inlet,delta,expected", [
    (27.0, 20.0, False),  # thresholds are strict
    (27.1, 12.0, True),
    (24.0, 20.1, True),
    (24.0, 12.0, False),
])
def test_hotspot_thresholds(inlet, delta, expected):
    assert is_hotspot(inlet, delta) is expected


def test_rolling_pue_formula():
    assert rolling_pue(17.0, 4.0) == pytest.approx(1.10 * (1 + 4.0 / 17.0))


def test_cool_window_after_surge_resolves_only_that_rack():
    actions = hotspot_actions([window("RACK-02", 0, 28.5), window("RACK-02", 1, 28.0),
                               window("RACK-02", 3, 22.0), window("RACK-01", 3, 22.0)])
    assert [(a.kind, a.window.rack_id, a.window.start.minute) for a in actions] == [
        ("ALERT", "RACK-02", 0), ("ALERT", "RACK-02", 1),
        ("RESOLVE", "RACK-01", 3), ("RESOLVE", "RACK-02", 3)]


def test_breach_after_cool_window_stays_active_regardless_of_arrival_order():
    actions = hotspot_actions([window("RACK-02", 6, 28.5), window("RACK-02", 2, 22.0)])
    assert [(a.kind, a.window.start.minute) for a in actions] == [("RESOLVE", 2), ("ALERT", 6)]


def test_only_latest_cool_window_per_rack_resolves():
    actions = hotspot_actions([window("RACK-02", m, 22.0) for m in range(4)])
    assert [(a.kind, a.window.start.minute) for a in actions] == [("RESOLVE", 3)]


def test_high_delta_t_alone_keeps_the_alert_active():
    assert [a.kind for a in hotspot_actions([window("RACK-03", 0, 22.0, delta=21.0)])] == ["ALERT"]


def _hot_blocks(rack, blocks):
    dev = next(d for d in build_fleet() if d.rack_id == rack and d.device_type == "server")
    rng = random.Random(11)
    base = datetime(2026, 1, 5, tzinfo=timezone.utc)
    hot = 0
    for b in range(blocks):
        m = make_payload(dev, base + timedelta(seconds=b * SURGE_BLOCK_SECONDS), rng)["metrics"]
        if m["inlet_temp_c"] > 27.0:
            hot += 1
            assert 7.9 <= m["outlet_temp_c"] - m["inlet_temp_c"] <= 16.1
    return hot


def test_other_racks_spike_mildly_and_rarely_while_hpc_dominates():
    blocks = MILD_SPIKE_EVERY_BLOCKS * SURGE_EVERY_BLOCKS
    hpc = _hot_blocks(HPC_RACK, blocks)
    mild = {r: _hot_blocks(r, blocks) for r in MILD_SPIKE_BLOCK_OFFSETS}
    assert all(n == blocks // MILD_SPIKE_EVERY_BLOCKS for n in mild.values())
    assert 0.85 <= hpc / (hpc + sum(mild.values())) <= 0.90


def test_mild_spike_inlet_is_just_over_the_ashrae_limit():
    rack, offset = next(iter(MILD_SPIKE_BLOCK_OFFSETS.items()))
    dev = next(d for d in build_fleet() if d.rack_id == rack and d.device_type == "server")
    when = datetime.fromtimestamp((offset + MILD_SPIKE_EVERY_BLOCKS * 7) * SURGE_BLOCK_SECONDS, timezone.utc)
    rng = random.Random(2)
    assert all(27.1 <= make_payload(dev, when, rng)["metrics"]["inlet_temp_c"] <= 27.6 for _ in range(50))


def test_hotspot_reason_distinguishes_inlet_delta_t_and_both():
    assert hotspot_reason(28.0, 12.0, 12.0, 11.0) == "INLET"
    assert hotspot_reason(22.0, 19.0, 18.0, 12.0) == "DELTA_T"
    assert hotspot_reason(28.0, 19.0, 18.0, 12.0) == "INLET_AND_DELTA_T"
    assert hotspot_reason(24.0, 15.0, 15.0, 12.0) is None


def test_relative_delta_t_against_peers_raises_delta_t_alert_and_resolves_when_normal():
    batch0 = [
        window("RACK-01", 0, 21.0, delta=13.0, avg_delta=12.0),
        window("RACK-02", 0, 22.0, delta=13.0, avg_delta=12.0),
        window("RACK-03", 0, 21.0, delta=19.2, avg_delta=18.5),
        window("RACK-04", 0, 21.5, delta=13.0, avg_delta=12.0),
    ]
    actions0 = hotspot_actions(batch0)
    by_rack0 = {a.window.rack_id: a for a in actions0}
    assert by_rack0["RACK-03"].kind == "ALERT"
    assert by_rack0["RACK-03"].reason == "DELTA_T"
    assert by_rack0["RACK-03"].peer_avg_delta_t_c == pytest.approx(12.0)
    assert all(by_rack0[r].kind == "RESOLVE" for r in ("RACK-01", "RACK-02", "RACK-04"))

    batch1 = [
        window("RACK-01", 1, 21.0, delta=13.0, avg_delta=12.0),
        window("RACK-02", 1, 22.0, delta=13.0, avg_delta=12.0),
        window("RACK-03", 1, 21.0, delta=13.5, avg_delta=13.0),
        window("RACK-04", 1, 21.5, delta=13.0, avg_delta=12.0),
    ]
    actions1 = hotspot_actions(batch1)
    assert all(a.kind == "RESOLVE" for a in actions1)


def test_fan_fault_episode_drops_fan_rpm_and_raises_delta_t_only_on_fault_rack():
    fleet = {d.device_id: d for d in build_fleet()}
    fault_when = datetime.fromtimestamp(
        (FAN_FAULT_EVERY_BLOCKS * 10 + FAN_FAULT_BLOCK_OFFSET) * SURGE_BLOCK_SECONDS,
        timezone.utc,
    )
    calm_when = datetime.fromtimestamp(
        (FAN_FAULT_EVERY_BLOCKS * 10 + FAN_FAULT_BLOCK_OFFSET + 1) * SURGE_BLOCK_SECONDS,
        timezone.utc,
    )
    rng = random.Random(7)
    assert FAN_FAULT_RACK != HPC_RACK
    for _ in range(30):
        fault = make_payload(fleet["srv-r03-01"], fault_when, rng)["metrics"]
        assert 1200 <= fault["fan_rpm"] <= 1800
        assert 17.5 <= fault["outlet_temp_c"] - fault["inlet_temp_c"] <= 20.0
        assert fault["inlet_temp_c"] <= 22.5
        peer = make_payload(fleet["srv-r01-01"], fault_when, rng)["metrics"]
        assert 3000 <= peer["fan_rpm"] <= 6000
        assert peer["outlet_temp_c"] - peer["inlet_temp_c"] <= 16.1
        recovered = make_payload(fleet["srv-r03-01"], calm_when, rng)["metrics"]
        assert 3000 <= recovered["fan_rpm"] <= 6000


def test_fan_fault_exceeds_relative_threshold_even_at_peak_diurnal_load():
    # 14:00 UTC is peak diurnal compute load (epoch // 300 % 10 != 0 so RACK-02 is not surging).
    peak = datetime(2026, 12, 3, 14, 10, 0, tzinfo=timezone.utc)
    rng = random.Random(19)
    fleet = [d for d in build_fleet() if d.device_type == "server"]
    by_rack: dict[str, list[dict]] = {}
    for _ in range(30):
        for dev in fleet:
            by_rack.setdefault(dev.rack_id, []).append(
                make_payload(dev, peak, rng, fan_fault_every=1)["metrics"]
            )
    windows = []
    for rack_id, samples in sorted(by_rack.items()):
        avg_inlet = sum(m["inlet_temp_c"] for m in samples) / len(samples)
        deltas = [m["outlet_temp_c"] - m["inlet_temp_c"] for m in samples]
        windows.append(
            HotspotWindow(rack_id, peak, peak + timedelta(minutes=5),
                          avg_inlet, max(deltas), sum(deltas) / len(deltas))
        )
    actions = {a.window.rack_id: a for a in hotspot_actions(windows)}
    assert actions["RACK-03"].kind == "ALERT"
    assert actions["RACK-03"].reason == "DELTA_T"
    assert actions["RACK-03"].window.max_delta_t_c <= 20.0
