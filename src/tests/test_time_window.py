import random
from datetime import datetime, timedelta, timezone

import pytest

from simulator.backfill_7days import FLEET, HOURS, resolve_window, synthetic_offset
from simulator.generator import SURGE_EVERY_BLOCKS, build_fleet, make_payload
from simulator.main import parse_surge_every

NOW = datetime(2026, 11, 25, 14, 37, 12, tzinfo=timezone.utc)
CALM = datetime(2026, 11, 18, 13, 25, 0, tzinfo=timezone.utc)  # epoch//300 % 10 != 0


def test_default_window_is_168_complete_hours_before_the_running_hour():
    start, end = resolve_window(NOW)
    assert (start, end) == (datetime(2026, 11, 18, 14, tzinfo=timezone.utc), datetime(2026, 11, 25, 14, tzinfo=timezone.utc))
    assert end - start == timedelta(hours=HOURS)


def test_window_converts_local_clock_to_utc_hour():
    wib = timezone(timedelta(hours=7))
    assert resolve_window(NOW.astimezone(wib)) == resolve_window(NOW)


def test_pinned_start_is_honoured_when_aligned_and_complete():
    start, end = resolve_window(NOW, "2026-11-10T07:00:00+07:00")
    assert start == datetime(2026, 11, 10, 0, tzinfo=timezone.utc)
    assert end == start + timedelta(hours=HOURS)


@pytest.mark.parametrize("pinned", [
    "2026-11-10T00:00:00",        # no timezone
    "2026-11-10T00:30:00+00:00",  # not hour-aligned
    "2026-11-20T00:00:00+00:00",  # window would reach past the running hour
])
def test_invalid_pinned_start_is_rejected(pinned):
    with pytest.raises(ValueError):
        resolve_window(NOW, pinned)


def test_synthetic_offsets_are_unique_and_independent_of_window_placement():
    instants = [datetime(2026, 11, 25, 9, tzinfo=timezone.utc) + timedelta(minutes=m) for m in range(120)]
    offsets = [synthetic_offset(i, d) for i in instants for d in range(len(FLEET))]
    assert len(set(offsets)) == len(offsets)
    # The same instant maps to the same coordinate whichever window seeds it, so reruns replace in place.
    assert synthetic_offset(instants[5], 3) == synthetic_offset(instants[5] + timedelta(seconds=40), 3)


def test_surge_every_defaults_and_validates():
    assert parse_surge_every("") == SURGE_EVERY_BLOCKS
    assert parse_surge_every(" 2 ") == 2
    with pytest.raises(ValueError):
        parse_surge_every("0")


def test_configured_surge_cadence_reaches_the_hpc_rack_without_touching_the_default():
    hpc = next(d for d in build_fleet() if d.device_id == "srv-r02-01")
    rng = random.Random(5)
    assert make_payload(hpc, CALM, rng)["metrics"]["inlet_temp_c"] <= 24.0
    assert make_payload(hpc, CALM, rng, parse_surge_every("1"))["metrics"]["inlet_temp_c"] >= 27.5
