"""Cross-service constants shared by the bridge, ETL and backfill (single source of truth)."""

# device_type -> Kafka topic carrying that type's telemetry.
TOPIC_MAP = {"server": "telemetry.servers", "pdu": "telemetry.pdus", "crac": "telemetry.cracs"}

# Kafka bootstrap creates telemetry input and analytics output topics from this inventory.
KAFKA_TOPICS = (*TOPIC_MAP.values(), "telemetry.pue", "alerts.hotspot", "alerts.heartbeat")

# Facility power = overhead factor x (IT + cooling), per the assignment's PUE formula.
FACILITY_OVERHEAD_FACTOR = 1.10

# Common historical/streaming ASHRAE inlet, absolute Delta-T, and peer-relative Delta-T alert limits.
HOTSPOT_INLET_C = 27.0
HOTSPOT_DELTA_T_C = 20.0
HOTSPOT_RELATIVE_DELTA_T_C = 5.0
