import pytest

from bridge.router import route

RAW = b'{"device_id": "x", "metrics": {"cpu_pct": null}}'


@pytest.mark.parametrize(
    "topic,kafka_topic,key",
    [
        ("datacenter/rack/RACK-01/server/srv-r01-01", "telemetry.servers", b"srv-r01-01"),
        ("datacenter/rack/RACK-04/pdu/pdu-r04", "telemetry.pdus", b"pdu-r04"),
        ("datacenter/facility/crac/crac-02", "telemetry.cracs", b"crac-02"),
    ],
)
def test_topic_maps_to_kafka_topic_keyed_by_device_id(topic, kafka_topic, key):
    msg = route(topic, RAW)
    assert (msg.topic, msg.key) == (kafka_topic, key)


def test_value_is_forwarded_byte_for_byte_so_dirty_data_is_preserved():
    assert route("datacenter/facility/crac/crac-01", RAW).value == RAW


def test_key_comes_from_topic_even_when_payload_is_not_json():
    assert route("datacenter/rack/RACK-02/server/srv-r02-01", b"\xff garbage").key == b"srv-r02-01"


@pytest.mark.parametrize(
    "topic",
    [
        "datacenter/rack/RACK-01/fan/fan-01",
        "other/rack/RACK-01/server/srv-r01-01",
        "datacenter/facility/crac",
        "datacenter/rack/RACK-01/server/srv-r01-01/extra",
        "$SYS/broker/uptime",
    ],
)
def test_unknown_topics_are_not_routed(topic):
    assert route(topic, RAW) is None
