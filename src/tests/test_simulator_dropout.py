import json
from datetime import datetime, timedelta, timezone

import pytest

from simulator import main as simulator


@pytest.mark.parametrize("offset, expected", [(0, True), (149, True), (150, False), (899, False), (900, True)])
def test_outage_window_boundaries(offset, expected):
    cycle_start = datetime.fromtimestamp(900 * 2_000_000, timezone.utc)
    assert simulator.is_in_outage(cycle_start + timedelta(seconds=offset), 900, 150) is expected


def test_simulator_skips_only_target_during_outage(monkeypatch, tmp_path):
    cycle_start = datetime.fromtimestamp(900 * 2_000_000, timezone.utc)

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cycle_start

    class OneTickEvent:
        def __init__(self):
            self.checks = 0

        def is_set(self):
            self.checks += 1
            return self.checks > 1

        def wait(self, seconds):
            pass

        def set(self):
            pass

    class Client:
        def __init__(self, *args, **kwargs):
            self.messages = []

        def connect_async(self, *args):
            pass

        def loop_start(self):
            pass

        def publish(self, topic, payload, qos):
            self.messages.append(json.loads(payload))

        def loop_stop(self):
            pass

        def disconnect(self):
            pass

    client = Client()
    monkeypatch.setattr(simulator, "datetime", FixedDatetime)
    monkeypatch.setattr(simulator.threading, "Event", OneTickEvent)
    monkeypatch.setattr(simulator.signal, "signal", lambda *args: None)
    monkeypatch.setattr(simulator.mqtt, "Client", lambda *args, **kwargs: client)
    monkeypatch.setenv("DIRTY_RATE", "0")
    monkeypatch.setenv("GROUND_TRUTH_PATH", str(tmp_path / "ground_truth.json"))
    monkeypatch.setenv("SIM_DROPOUT_INTERVAL_S", "900")
    monkeypatch.setenv("SIM_DROPOUT_DURATION_S", "150")
    monkeypatch.setenv("SIM_DROPOUT_DEVICE", "srv-r03-04")

    simulator.main()

    ids = [message["device_id"] for message in client.messages]
    assert len(ids) == 21
    assert "srv-r03-04" not in ids
    assert set(ids) == {device.device_id for device in simulator.build_fleet()} - {"srv-r03-04"}
    gt = json.loads((tmp_path / "ground_truth.json").read_text())
    assert gt["dropout_count"] == 1
    assert gt["dropout_events"][0]["device_id"] == "srv-r03-04"
    assert gt["dropout_events"][0]["injection_type"] == "heartbeat_dropout"
    assert gt["dropout_events"][0]["duration_s"] == 150.0


def test_simulator_resumes_target_after_outage(monkeypatch, tmp_path, caplog):
    cycle_start = datetime.fromtimestamp(900 * 2_000_000, timezone.utc)

    class Clock(datetime):
        calls = 0

        @classmethod
        def now(cls, tz=None):
            cls.calls += 1
            return cycle_start + timedelta(seconds=149 if cls.calls <= 2 else 150)

    class TwoTickEvent:
        def __init__(self):
            self.checks = 0

        def is_set(self):
            self.checks += 1
            return self.checks > 2

        def wait(self, seconds):
            pass

        def set(self):
            pass

    class Client:
        def __init__(self, *args, **kwargs):
            self.ids = []

        def connect_async(self, *args):
            pass

        def loop_start(self):
            pass

        def publish(self, topic, payload, qos):
            self.ids.append(json.loads(payload)["device_id"])

        def loop_stop(self):
            pass

        def disconnect(self):
            pass

    client = Client()
    monkeypatch.setattr(simulator, "datetime", Clock)
    monkeypatch.setattr(simulator.threading, "Event", TwoTickEvent)
    monkeypatch.setattr(simulator.signal, "signal", lambda *args: None)
    monkeypatch.setattr(simulator.mqtt, "Client", lambda *args, **kwargs: client)
    monkeypatch.setenv("DIRTY_RATE", "0")
    monkeypatch.setenv("GROUND_TRUTH_PATH", str(tmp_path / "ground_truth.json"))
    monkeypatch.setenv("SIM_DROPOUT_INTERVAL_S", "900")
    monkeypatch.setenv("SIM_DROPOUT_DURATION_S", "150")
    monkeypatch.setenv("SIM_DROPOUT_DEVICE", "srv-r03-04")

    with caplog.at_level("INFO", logger="simulator"):
        simulator.main()

    assert len(client.ids) == 43
    assert client.ids.count("srv-r03-04") == 1
    assert caplog.messages.count("Simulating device outage for srv-r03-04 (duration 150s)") == 1
    assert caplog.messages.count("Device srv-r03-04 recovered from outage, resuming telemetry") == 1
    gt = json.loads((tmp_path / "ground_truth.json").read_text())
    assert gt["dropout_count"] == 1


def test_dropout_ground_truth_deduplicates_same_window_and_tracks_new_cycle(tmp_path):
    from simulator.injector import Injector

    path = tmp_path / "gt.json"
    t0 = datetime.fromtimestamp(900 * 2_000_000, timezone.utc)
    first = Injector(0.0, __import__("random").Random(1))
    first.record_dropout("srv-r03-04", t0 + timedelta(seconds=5), 150.0, window_start_s=int(t0.timestamp()))
    first.write_ground_truth(path, total_messages=21)

    second = Injector(0.0, __import__("random").Random(2))
    second.resume_from(path)
    # Restarting mid-outage in the same 900s window must not double-count.
    second.record_dropout("srv-r03-04", t0 + timedelta(seconds=30), 150.0, window_start_s=int(t0.timestamp()))
    # The next outage cycle is counted separately.
    t1 = t0 + timedelta(seconds=900)
    second.record_dropout("srv-r03-04", t1, 150.0, window_start_s=int(t1.timestamp()))
    second.write_ground_truth(path, total_messages=42)

    gt = json.loads(path.read_text())
    assert gt["dropout_count"] == 2
    assert [ev["window_start_s"] for ev in gt["dropout_events"]] == [int(t0.timestamp()), int(t1.timestamp())]
