"""Cross-service constants shared by the bridge, ETL and backfill (single source of truth)."""

# device_type -> Kafka topic carrying that type's telemetry.
TOPIC_MAP = {"server": "telemetry.servers", "pdu": "telemetry.pdus", "crac": "telemetry.cracs"}

# Facility power = overhead factor x (IT + cooling), per the assignment's PUE formula.
FACILITY_OVERHEAD_FACTOR = 1.10
