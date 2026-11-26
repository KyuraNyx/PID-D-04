import random
from datetime import datetime, timedelta, timezone

import pytest

from simulator.generator import (HPC_RACK, MILD_SPIKE_BLOCK_OFFSETS, MILD_SPIKE_EVERY_BLOCKS,
                                 SURGE_BLOCK_SECONDS, SURGE_EVERY_BLOCKS, build_fleet, make_payload)
from streaming.rules import HotspotWindow, hotspot_actions, is_hotspot, rolling_pue

T0 = datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc)


def window(rack, minute, inlet, delta=12.0):
    start = T0 + timedelta(minutes=minute)
    return HotspotWindow(rack, start, start + timedelta(minutes=5), inlet, delta)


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
