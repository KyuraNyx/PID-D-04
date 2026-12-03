"""Unit tests for streaming package imports, atomic hotspot batch alerts, and PUE guards."""
import importlib
import sys
from datetime import datetime, timedelta, timezone
from types import ModuleType, SimpleNamespace

import pytest

from streaming.rules import rolling_pue


def _load_streaming_main(monkeypatch):
    """Import streaming.main with lightweight pyspark stubs when pyspark is not installed locally."""
    try:
        return importlib.import_module("streaming.main")
    except ModuleNotFoundError as exc:
        if exc.name != "pyspark":
            raise

    pyspark_mod = ModuleType("pyspark")
    sql_mod = ModuleType("pyspark.sql")
    types_mod = ModuleType("pyspark.sql.types")
    functions_mod = ModuleType("pyspark.sql.functions")

    class _AnyType:
        def __init__(self, *args, **kwargs):
            pass

    types_mod.StructType = _AnyType
    types_mod.StructField = _AnyType
    types_mod.StringType = _AnyType
    types_mod.DoubleType = _AnyType
    sql_mod.SparkSession = object
    sql_mod.functions = functions_mod
    sql_mod.types = types_mod
    pyspark_mod.sql = sql_mod

    monkeypatch.setitem(sys.modules, "pyspark", pyspark_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql.types", types_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_mod)
    sys.modules.pop("streaming.main", None)
    return importlib.import_module("streaming.main")


def test_streaming_submodules_are_importable_as_package(monkeypatch):
    ddl = importlib.import_module("streaming.ddl")
    rules = importlib.import_module("streaming.rules")
    sink = importlib.import_module("streaming.sink")
    watchdog = importlib.import_module("streaming.watchdog")
    main = _load_streaming_main(monkeypatch)
    assert hasattr(ddl, "STATEMENTS")
    assert hasattr(rules, "hotspot_actions")
    assert hasattr(sink, "publish")
    assert hasattr(watchdog, "check_once")
    assert hasattr(main, "publish_hotspot_batch")


def test_publish_hotspot_batch_retry_still_emits_resolved_after_publish_failure(monkeypatch):
    streaming_main = _load_streaming_main(monkeypatch)
    monkeypatch.setenv("POSTGRES_DSN", "dbname=dummy")

    # Simulated DB state: RACK-02 currently has an ACTIVE alert.
    committed = {"status": "ACTIVE"}

    class FakeCursor:
        def __init__(self, tx_state):
            self.tx_state = tx_state
            self.rowcount = 0

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def execute(self, sql, params):
            if "UPDATE alert_hotspot SET status = 'RESOLVED'" in sql:
                if self.tx_state["status"] == "ACTIVE":
                    self.tx_state["status"] = "RESOLVED"
                    self.rowcount = 1
                else:
                    self.rowcount = 0
            else:
                self.rowcount = 1

    class FakeConn:
        def __enter__(self):
            self.tx_state = dict(committed)
            return self

        def __exit__(self, exc_type, exc, tb):
            if exc_type is None:
                committed.update(self.tx_state)
            return False

        def cursor(self):
            return FakeCursor(self.tx_state)

    monkeypatch.setattr(streaming_main.psycopg, "connect", lambda dsn: FakeConn())

    delivered = []
    attempts = {"count": 0}

    def flaky_publish(events):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("transient Kafka failure")
        delivered.extend(events)

    monkeypatch.setattr(streaming_main, "publish", flaky_publish)

    t0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    cool_row = SimpleNamespace(
        rack_id="RACK-02",
        window=SimpleNamespace(start=t0.replace(tzinfo=None), end=(t0 + timedelta(minutes=5)).replace(tzinfo=None)),
        avg_inlet_temp_c=22.0,
        max_delta_t_c=11.0,
        avg_delta_t_c=10.5,
    )
    batch = SimpleNamespace(collect=lambda: [cool_row])

    with pytest.raises(RuntimeError, match="transient Kafka failure"):
        streaming_main.publish_hotspot_batch(batch, batch_id=1)

    assert committed["status"] == "ACTIVE"
    assert delivered == []

    streaming_main.publish_hotspot_batch(batch, batch_id=1)
    assert committed["status"] == "RESOLVED"
    assert len(delivered) == 1
    topic, key, payload = delivered[0]
    assert topic == "alerts.hotspot"
    assert key == "RACK-02"
    assert payload["status"] == "RESOLVED"


@pytest.mark.parametrize("bad_it_kw", [0.0, -5.0])
def test_rolling_pue_rejects_non_positive_it_power(bad_it_kw):
    with pytest.raises(ValueError, match="total_it_kw"):
        rolling_pue(bad_it_kw, 4.0)
