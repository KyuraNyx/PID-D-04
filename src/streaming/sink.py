"""Kafka publishing shared by the streaming queries and the heartbeat watchdog."""
import json
import os
from functools import lru_cache

from confluent_kafka import Producer


@lru_cache(maxsize=1)
def _producer() -> Producer:
    return Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "enable.idempotence": True})


def publish(events: list[tuple[str, str, dict]]) -> None:
    """Deliver (topic, key, payload) events; raises if any is not acknowledged within 10 s."""
    if not events:
        return
    producer = _producer()
    errors = []

    def delivered(error, _message):
        if error:
            errors.append(error)

    for topic, key, payload in events:
        producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode(), on_delivery=delivered)
        producer.poll(0)
    if producer.flush(10) or errors:
        raise RuntimeError(f"Kafka delivery failed: {errors}")
