"""Event-time rack hotspot detection; update-mode windows publish immediately."""
import json
import logging
import os
from datetime import timezone

import psycopg
from confluent_kafka import Producer
from pyspark.sql import SparkSession, functions as F, types as T

log = logging.getLogger("hotspot")
SCHEMA = T.StructType([
    T.StructField("device_id", T.StringType()),
    T.StructField("rack_id", T.StringType()),
    T.StructField("device_type", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("metrics", T.StructType([
        T.StructField("inlet_temp_c", T.DoubleType()),
        T.StructField("outlet_temp_c", T.DoubleType()),
    ])),
])

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS alert_hotspot (
    rack_id text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    avg_inlet_temp_c double precision NOT NULL,
    max_delta_t_c double precision NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rack_id, window_start)
)
"""
UPSERT = """
INSERT INTO alert_hotspot
    (rack_id, window_start, window_end, avg_inlet_temp_c, max_delta_t_c, updated_at)
VALUES (%s, %s, %s, %s, %s, now())
ON CONFLICT (rack_id, window_start) DO UPDATE SET
    avg_inlet_temp_c = EXCLUDED.avg_inlet_temp_c,
    max_delta_t_c = EXCLUDED.max_delta_t_c,
    updated_at = now()
"""


def hotspot_windows(kafka):
    """Validate fields before aggregation so bad simulator data cannot fabricate alerts."""
    parsed = kafka.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("p")).select("p.*")
    valid = (parsed.withColumn("event_time", F.to_timestamp("timestamp"))
        .withColumn("inlet", F.col("metrics.inlet_temp_c"))
        .withColumn("outlet", F.col("metrics.outlet_temp_c"))
        .filter((F.col("device_type") == "server") & F.col("rack_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("inlet").between(0.0, 60.0)
            & F.col("outlet").between(0.0, 80.0)))
    return (valid.withWatermark("event_time", "5 minutes")
        .groupBy(F.window("event_time", "5 minutes", "1 minute"), "rack_id")
        .agg(F.avg("inlet").alias("avg_inlet_temp_c"),
             F.max(F.col("outlet") - F.col("inlet")).alias("max_delta_t_c"))
        .filter((F.col("avg_inlet_temp_c") > 27.0) | (F.col("max_delta_t_c") > 20.0)))


def publish_batch(batch, batch_id):
    # foreachBatch runs on the driver; rack/window cardinality is bounded by watermark.
    rows = batch.collect()
    if not rows:
        return
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "enable.idempotence": True})
    errors = []

    def delivered(error, _message):
        if error:
            errors.append(error)

    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        with conn.cursor() as cur:
            for row in rows:
                start = row.window.start.replace(tzinfo=timezone.utc)
                end = row.window.end.replace(tzinfo=timezone.utc)
                cur.execute(UPSERT, (row.rack_id, start, end,
                                     row.avg_inlet_temp_c, row.max_delta_t_c))
        # Commit PostgreSQL before Kafka: retrying an incomplete batch upserts the same row.
    for row in rows:
        event = {
            "rack_id": row.rack_id,
            "window_start": row.window.start.replace(tzinfo=timezone.utc).isoformat(),
            "window_end": row.window.end.replace(tzinfo=timezone.utc).isoformat(),
            "avg_inlet_temp_c": row.avg_inlet_temp_c,
            "max_delta_t_c": row.max_delta_t_c,
        }
        producer.produce("alerts.hotspot", key=row.rack_id.encode(),
                         value=json.dumps(event).encode(), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(10) or errors:
        raise RuntimeError(f"Kafka alert delivery failed: {errors}")
    log.info("batch=%d alerts=%d", batch_id, len(rows))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as conn:
        conn.execute(CREATE_TABLE)
    spark = (SparkSession.builder.appName("rack-hotspot")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
              .option("subscribe", "telemetry.servers")
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", "5000")
              .load())
    query = (hotspot_windows(source).writeStream.outputMode("update")
             .option("checkpointLocation", os.environ.get("SPARK_CHECKPOINT", "/checkpoints/hotspot"))
             .trigger(processingTime="1 second")
             .foreachBatch(publish_batch).start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
