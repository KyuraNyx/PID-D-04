"""Event-time streaming analytics: rack hotspot alerts (with recovery), rolling PUE, device liveness."""
import logging
import os
import threading
from datetime import timezone

import psycopg
from pyspark.sql import SparkSession, functions as F, types as T

from constants import TOPIC_MAP

from streaming import ddl, watchdog
from streaming.rules import HotspotWindow, hotspot_actions, rolling_pue
from streaming.sink import publish

log = logging.getLogger("streaming")
_PEER_DELTA_T: dict = {}
_MAX_CACHED_WINDOWS = 32
SCHEMA = T.StructType([
    T.StructField("device_id", T.StringType()),
    T.StructField("rack_id", T.StringType()),
    T.StructField("device_type", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("metrics", T.StructType([
        T.StructField("inlet_temp_c", T.DoubleType()),
        T.StructField("outlet_temp_c", T.DoubleType()),
        T.StructField("power_kw", T.DoubleType()),
        T.StructField("cpu_pct", T.DoubleType()),
        T.StructField("mem_pct", T.DoubleType()),
        T.StructField("fan_rpm", T.DoubleType()),
    ])),
])

# Status is deliberately not touched on conflict: a window already resolved stays resolved.
UPSERT_ALERT = """
INSERT INTO alert_hotspot
    (rack_id, window_start, window_end, avg_inlet_temp_c, max_delta_t_c,
     avg_delta_t_c, peer_avg_delta_t_c, alert_reason, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
ON CONFLICT (rack_id, window_start) DO UPDATE SET
    avg_inlet_temp_c = EXCLUDED.avg_inlet_temp_c,
    max_delta_t_c = EXCLUDED.max_delta_t_c,
    avg_delta_t_c = EXCLUDED.avg_delta_t_c,
    peer_avg_delta_t_c = EXCLUDED.peer_avg_delta_t_c,
    alert_reason = EXCLUDED.alert_reason,
    updated_at = now()
"""
RESOLVE_ALERTS = """
UPDATE alert_hotspot SET status = 'RESOLVED', resolved_at = now(), updated_at = now()
WHERE rack_id = %s AND status = 'ACTIVE' AND window_start <= %s
"""
UPSERT_PUE = """
INSERT INTO streaming_pue
    (window_start, window_end, total_it_kw, total_cooling_kw, pue_ratio, updated_at)
VALUES (%s, %s, %s, %s, %s, now())
ON CONFLICT (window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    total_it_kw = EXCLUDED.total_it_kw,
    total_cooling_kw = EXCLUDED.total_cooling_kw,
    pue_ratio = EXCLUDED.pue_ratio,
    updated_at = now()
"""
UPSERT_RACK_METRICS = """
INSERT INTO streaming_rack_metrics
    (rack_id, window_start, window_end, avg_inlet_temp_c, avg_outlet_temp_c, delta_t_c,
     avg_cpu_pct, avg_mem_pct, avg_fan_rpm, updated_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
ON CONFLICT (rack_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    avg_inlet_temp_c = EXCLUDED.avg_inlet_temp_c,
    avg_outlet_temp_c = EXCLUDED.avg_outlet_temp_c,
    delta_t_c = EXCLUDED.delta_t_c,
    avg_cpu_pct = EXCLUDED.avg_cpu_pct,
    avg_mem_pct = EXCLUDED.avg_mem_pct,
    avg_fan_rpm = EXCLUDED.avg_fan_rpm,
    updated_at = now()
"""
UPSERT_LAST_SEEN = """
INSERT INTO device_last_seen (device_id, last_seen) VALUES (%s, LEAST(%s, now()))
ON CONFLICT (device_id) DO UPDATE SET last_seen = GREATEST(device_last_seen.last_seen, EXCLUDED.last_seen)
"""


def parse(kafka):
    """Decode records; unparseable ones have NULL fields and are dropped by the downstream filters."""
    parsed = kafka.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("p")).select("p.*")
    return (parsed.withColumn("event_time", F.to_timestamp("timestamp"))
            .withColumn("inlet", F.col("metrics.inlet_temp_c"))
            .withColumn("outlet", F.col("metrics.outlet_temp_c"))
            .withColumn("power_kw", F.col("metrics.power_kw")))


def valid_server_metrics(parsed):
    """Exclude invalid telemetry from both rack temperature and hotspot windows."""
    return parsed.filter((F.col("device_type") == "server") & F.col("rack_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("inlet").between(0.0, 60.0)
        & F.col("outlet").between(0.0, 80.0))


def hotspot_windows(parsed):
    """Emit updated 5-minute windows, including cool ones that resolve an alert."""
    return (valid_server_metrics(parsed).withWatermark("event_time", "5 minutes")
        .groupBy(F.window("event_time", "5 minutes", "1 minute"), "rack_id")
        .agg(F.avg("inlet").alias("avg_inlet_temp_c"),
             F.max(F.col("outlet") - F.col("inlet")).alias("max_delta_t_c"),
             F.avg(F.col("outlet") - F.col("inlet")).alias("avg_delta_t_c")))


def rack_minute_windows(parsed):
    """Tumbling event-time minute window per rack for live server telemetry."""
    return (valid_server_metrics(parsed).withWatermark("event_time", "5 minutes")
        .groupBy(F.window("event_time", "1 minute"), "rack_id")
        .agg(F.avg("inlet").alias("avg_inlet_temp_c"),
             F.avg("outlet").alias("avg_outlet_temp_c"),
             F.avg(F.col("outlet") - F.col("inlet")).alias("delta_t_c"),
             F.avg(F.when(F.col("metrics.cpu_pct").between(0, 100), F.col("metrics.cpu_pct"))).alias("avg_cpu_pct"),
             F.avg(F.when(F.col("metrics.mem_pct").between(0, 100), F.col("metrics.mem_pct"))).alias("avg_mem_pct"),
             F.avg(F.when(F.col("metrics.fan_rpm") >= 0, F.col("metrics.fan_rpm"))).alias("avg_fan_rpm")))


def pue_windows(parsed):
    """Facility kW per window = sum over devices of each device's mean power.

    A raw sum over samples would scale with the publish rate; mean-per-device times device count is
    the same sum with the sampling rate cancelled out.
    """
    valid = parsed.filter(F.col("device_type").isin("pdu", "crac") & F.col("event_time").isNotNull()
        & F.col("device_id").isNotNull() & F.col("power_kw").between(0.0, 50.0))
    pdu, crac = F.col("device_type") == "pdu", F.col("device_type") == "crac"
    agg = (valid.withWatermark("event_time", "5 minutes")
        .groupBy(F.window("event_time", "5 minutes", "1 minute"))
        .agg(F.avg(F.when(pdu, F.col("power_kw"))).alias("avg_it"),
             F.approx_count_distinct(F.when(pdu, F.col("device_id"))).alias("n_pdu"),
             F.avg(F.when(crac, F.col("power_kw"))).alias("avg_cooling"),
             F.approx_count_distinct(F.when(crac, F.col("device_id"))).alias("n_crac")))
    return (agg.withColumn("total_it_kw", F.col("avg_it") * F.col("n_pdu"))
        .withColumn("total_cooling_kw", F.col("avg_cooling") * F.col("n_crac"))
        .filter((F.col("total_it_kw") > 0) & F.col("total_cooling_kw").isNotNull()))


def _utc(naive):
    return naive.replace(tzinfo=timezone.utc)  # session timezone is UTC


def publish_hotspot_batch(batch, batch_id):
    # foreachBatch runs on the driver; rack/window cardinality is bounded by watermark.
    windows = [
        HotspotWindow(r.rack_id, _utc(r.window.start), _utc(r.window.end),
                      r.avg_inlet_temp_c, r.max_delta_t_c, getattr(r, "avg_delta_t_c", None))
        for r in batch.collect()
    ]
    for w in windows:
        if w.avg_delta_t_c is not None:
            _PEER_DELTA_T.setdefault(w.start, {})[w.rack_id] = w.avg_delta_t_c
    if len(_PEER_DELTA_T) > _MAX_CACHED_WINDOWS:
        for stale in sorted(_PEER_DELTA_T)[:-_MAX_CACHED_WINDOWS]:
            _PEER_DELTA_T.pop(stale, None)
    actions = hotspot_actions(windows, peer_baselines=_PEER_DELTA_T)
    events = []
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        with conn.cursor() as cur:
            for a in actions:
                w = a.window
                if a.kind == "ALERT":
                    cur.execute(UPSERT_ALERT, (
                        w.rack_id, w.start, w.end, w.avg_inlet_temp_c, w.max_delta_t_c,
                        w.avg_delta_t_c, a.peer_avg_delta_t_c, a.reason or "INLET",
                    ))
                    events.append(("alerts.hotspot", w.rack_id, {
                        "rack_id": w.rack_id, "status": "ACTIVE", "alert_reason": a.reason,
                        "window_start": w.start.isoformat(), "window_end": w.end.isoformat(),
                        "avg_inlet_temp_c": w.avg_inlet_temp_c, "max_delta_t_c": w.max_delta_t_c,
                        "avg_delta_t_c": w.avg_delta_t_c, "peer_avg_delta_t_c": a.peer_avg_delta_t_c}))
                else:
                    cur.execute(RESOLVE_ALERTS, (w.rack_id, w.start))
                    if cur.rowcount:
                        events.append(("alerts.hotspot", w.rack_id, {
                            "rack_id": w.rack_id, "status": "RESOLVED", "event_time": w.end.isoformat()}))
        # Publish before commit: a Kafka failure rolls back so retries preserve RESOLVE rowcount.
        publish(events)
    log.info("hotspot batch=%d windows=%d events=%d", batch_id, len(actions), len(events))


def publish_rack_minute_batch(batch, batch_id):
    rows = [(r.rack_id, _utc(r.window.start), _utc(r.window.end),
             r.avg_inlet_temp_c, r.avg_outlet_temp_c, r.delta_t_c,
             r.avg_cpu_pct, r.avg_mem_pct, r.avg_fan_rpm) for r in batch.collect()]
    if not rows:
        return
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        conn.cursor().executemany(UPSERT_RACK_METRICS, rows)
    log.info("rack minute batch=%d windows=%d", batch_id, len(rows))


def publish_pue_batch(batch, batch_id):
    rows = [(_utc(r.window.start), _utc(r.window.end), r.total_it_kw, r.total_cooling_kw,
             rolling_pue(r.total_it_kw, r.total_cooling_kw)) for r in batch.collect()]
    if not rows:
        return
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        conn.cursor().executemany(UPSERT_PUE, rows)
    publish([("telemetry.pue", start.isoformat(), {
        "window_start": start.isoformat(), "window_end": end.isoformat(),
        "total_it_kw": it, "total_cooling_kw": cooling, "pue_ratio": pue})
        for start, end, it, cooling, pue in rows])
    log.info("pue batch=%d windows=%d", batch_id, len(rows))


def record_last_seen_batch(batch, batch_id):
    rows = (batch.filter(F.col("device_id").isNotNull() & F.col("event_time").isNotNull())
            .groupBy("device_id").agg(F.max("event_time").alias("last_seen")).collect())
    if not rows:
        return
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        conn.cursor().executemany(UPSERT_LAST_SEEN, [(r.device_id, _utc(r.last_seen)) for r in rows])


def start_query(spark, topics, transform, mode, sink, name, starting_offsets="earliest"):
    """One query per concern, each with its own subscription and checkpoint (state is not shareable)."""
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
              .option("subscribe", topics)
              .option("startingOffsets", starting_offsets)
              .option("maxOffsetsPerTrigger", "5000")
              .load())
    root = os.environ.get("SPARK_CHECKPOINT_ROOT", "/checkpoints")
    return (transform(parse(source)).writeStream.outputMode(mode)
            .option("checkpointLocation", f"{root}/{name}")
            .trigger(processingTime="1 second")
            .foreachBatch(sink).queryName(name).start())


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        for statement in ddl.STATEMENTS:
            conn.execute(statement)
    spark = (SparkSession.builder.appName("datacenter-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    start_query(spark, TOPIC_MAP["server"], hotspot_windows, "update", publish_hotspot_batch, "hotspot_v2")
    start_query(spark, TOPIC_MAP["server"], rack_minute_windows, "update",
                publish_rack_minute_batch, "rack_minute_v2", starting_offsets="latest")
    start_query(spark, ",".join(TOPIC_MAP[k] for k in ("pdu", "crac")), pue_windows,
                "update", publish_pue_batch, "pue")
    # Liveness only needs "now": replaying history would stamp devices with old last_seen and false-alarm.
    start_query(spark, ",".join(TOPIC_MAP.values()), lambda df: df, "append",
                record_last_seen_batch, "last_seen", starting_offsets="latest")
    stop = threading.Event()
    threading.Thread(target=watchdog.run_forever, args=(stop,), daemon=True, name="watchdog").start()
    try:
        spark.streams.awaitAnyTermination()
    finally:
        stop.set()


if __name__ == "__main__":
    main()
