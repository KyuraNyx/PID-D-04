"""MQTT -> Kafka bridge entrypoint."""
import logging
import os
import signal

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

from bridge.router import route

log = logging.getLogger("bridge")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    host = os.environ.get("MQTT_HOST", "localhost")
    port = int(os.environ.get("MQTT_PORT", "1883"))
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5, "enable.idempotence": True})

    def on_delivery(err, msg):
        if err is not None:
            log.error("delivery failed topic=%s: %s", msg.topic(), err)

    def on_connect(client, _userdata, _flags, reason_code, _props):
        log.info("mqtt connected rc=%s", reason_code)
        client.subscribe("datacenter/#", qos=1)

    def on_message(_client, _userdata, msg):
        routed = route(msg.topic, msg.payload)
        if routed is None:
            log.warning("unroutable topic %s", msg.topic)
            return
        while True:
            try:
                producer.produce(routed.topic, key=routed.key, value=routed.value, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    # Persistent session + fixed client_id so QoS1 messages queue across bridge restarts.
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pid-bridge", clean_session=False)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect_async(host, port)

    signal.signal(signal.SIGTERM, lambda *_: client.disconnect())
    signal.signal(signal.SIGINT, lambda *_: client.disconnect())
    client.loop_forever(retry_first_connection=True)
    producer.flush(10)


if __name__ == "__main__":
    main()
