"""Archive every telemetry Kafka record losslessly in MongoDB before committing offsets."""
import json
import logging
import os
from datetime import datetime, timezone

from bson.binary import Binary
from confluent_kafka import Consumer, KafkaException
from pymongo import MongoClient, UpdateOne

log = logging.getLogger("archive")
TOPICS = ("telemetry.servers", "telemetry.pdus", "telemetry.cracs")


def event_timestamp(value):
    """Malformed payloads remain archival, but cannot participate in event-time ETL."""
    try:
        stamp = json.loads(value)["timestamp"]
        return datetime.fromisoformat(stamp.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


def archive_batch(collection, messages) -> None:
    """Kafka coordinates make replays idempotent; retain even malformed JSON bytes."""
    operations = [
        UpdateOne(
            {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
            {"$setOnInsert": {
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "key": Binary(msg.key()) if msg.key() is not None else None,
                "payload": Binary(msg.value()) if msg.value() is not None else None,
                "kafka_timestamp_ms": msg.timestamp()[1],
                "arrival_timestamp": datetime.now(timezone.utc),
                "event_timestamp": event_timestamp(msg.value()),
            }},
            upsert=True,
        )
        for msg in messages
    ]
    if operations:
        collection.bulk_write(operations, ordered=False)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    mongo = MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=10000)
    collection = mongo[os.environ.get("MONGO_DB", "raw_documents")]["raw_telemetry"]
    collection.create_index([("topic", 1), ("partition", 1), ("offset", 1)], unique=True)
    collection.create_index("event_timestamp")
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"),
        "group.id": "raw-telemetry-archive",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(list(TOPICS))
    pending = []
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    raise KafkaException(msg.error())
                pending.append(msg)
            if pending and (len(pending) >= 200 or msg is None):
                archive_batch(collection, pending)
                consumer.commit(asynchronous=False)
                log.info("archived %d records", len(pending))
                pending.clear()
    finally:
        consumer.close()
        mongo.close()


if __name__ == "__main__":
    main()
