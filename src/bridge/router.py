"""Pure MQTT-topic -> Kafka-message routing; no broker I/O."""
from dataclasses import dataclass

KAFKA_TOPICS = {
    "server": "telemetry.servers",
    "pdu": "telemetry.pdus",
    "cracs": "telemetry.cracs",
}


@dataclass(frozen=True)
class KafkaMessage:
    topic: str
    key: bytes
    value: bytes


def route(mqtt_topic: str, payload: bytes) -> KafkaMessage | None:
    """Map an MQTT topic to a Kafka message, or None if the topic is unknown.

    The key is the device_id taken from the topic (not the payload) so that
    malformed/dirty payloads still partition correctly. The value is forwarded
    untouched.
    """
    parts = mqtt_topic.split("/")
    if len(parts) == 5 and parts[:2] == ["datacenter", "rack"] and parts[3] in ("server", "pdu"):
        kafka_topic = KAFKA_TOPICS[parts[3]]
    elif len(parts) == 4 and parts[:3] == ["datacenter", "facility", "crac"]:
        kafka_topic = KAFKA_TOPICS["cracs"]
    else:
        return None
    return KafkaMessage(kafka_topic, parts[-1].encode(), payload)
