-- UTC hour dimension; minute-grain server facts also retain their exact minute.
CREATE TABLE IF NOT EXISTS dim_rack (
    rack_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rack_id text NOT NULL UNIQUE,
    room_name text NOT NULL,
    max_u_capacity integer NOT NULL CHECK (max_u_capacity > 0),
    target_temp_c double precision NOT NULL,
    rated_power_kw double precision NOT NULL CHECK (rated_power_kw >= 0)
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id text NOT NULL UNIQUE,
    device_type text NOT NULL CHECK (device_type IN ('server', 'pdu', 'crac')),
    rack_key bigint REFERENCES dim_rack(rack_key),
    room_name text,
    model_name text NOT NULL,
    u_position integer,
    rated_power_kw double precision NOT NULL CHECK (rated_power_kw >= 0),
    CHECK ((device_type = 'crac' AND rack_key IS NULL AND room_name IS NOT NULL)
        OR (device_type <> 'crac' AND rack_key IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    full_timestamp timestamptz NOT NULL UNIQUE,
    year integer NOT NULL,
    month integer NOT NULL CHECK (month BETWEEN 1 AND 12),
    day integer NOT NULL CHECK (day BETWEEN 1 AND 31),
    hour integer NOT NULL CHECK (hour BETWEEN 0 AND 23),
    day_of_week integer NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    is_weekend boolean NOT NULL,
    CHECK (full_timestamp = date_trunc('hour', full_timestamp))
);

CREATE TABLE IF NOT EXISTS fact_server_metrics (
    fact_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_key bigint NOT NULL REFERENCES dim_device(device_key),
    rack_key bigint NOT NULL REFERENCES dim_rack(rack_key),
    time_key bigint NOT NULL REFERENCES dim_time(time_key),
    minute_timestamp timestamptz NOT NULL,
    avg_cpu_pct double precision NOT NULL CHECK (avg_cpu_pct BETWEEN 0 AND 100),
    avg_mem_pct double precision NOT NULL CHECK (avg_mem_pct BETWEEN 0 AND 100),
    avg_inlet_temp_c double precision NOT NULL,
    avg_outlet_temp_c double precision NOT NULL,
    avg_fan_rpm double precision NOT NULL CHECK (avg_fan_rpm >= 0),
    is_hotspot boolean NOT NULL,
    UNIQUE (device_key, minute_timestamp),
    CHECK (minute_timestamp = date_trunc('minute', minute_timestamp))
);
CREATE INDEX IF NOT EXISTS fact_server_metrics_time_idx ON fact_server_metrics(time_key);
CREATE INDEX IF NOT EXISTS fact_server_metrics_rack_idx ON fact_server_metrics(rack_key);

CREATE TABLE IF NOT EXISTS fact_facility_power_hourly (
    fact_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    time_key bigint NOT NULL UNIQUE REFERENCES dim_time(time_key),
    total_it_power_kwh double precision NOT NULL CHECK (total_it_power_kwh > 0),
    total_cooling_power_kwh double precision NOT NULL CHECK (total_cooling_power_kwh >= 0),
    total_facility_power_kwh double precision NOT NULL CHECK (total_facility_power_kwh > 0),
    pue_ratio double precision NOT NULL CHECK (pue_ratio >= 1)
);

-- raw_payload is TEXT (not JSONB): malformed JSON must remain auditable.
CREATE TABLE IF NOT EXISTS quarantine_invalid_metrics (
    quarantine_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    device_id text,
    "timestamp" timestamptz,
    raw_payload text NOT NULL,
    failure_reason text NOT NULL,
    error_category text NOT NULL,
    quarantine_timestamp timestamptz NOT NULL DEFAULT now()
);
-- Categories widen over time; drop/re-add keeps this file replay-safe on existing volumes.
ALTER TABLE quarantine_invalid_metrics DROP CONSTRAINT IF EXISTS quarantine_invalid_metrics_error_category_check;
ALTER TABLE quarantine_invalid_metrics ADD CONSTRAINT quarantine_invalid_metrics_error_category_check
    CHECK (error_category IN ('malformed', 'out_of_range', 'missing', 'duplicate', 'inconsistent_unit', 'counter_reset'));
CREATE INDEX IF NOT EXISTS quarantine_invalid_metrics_detected_idx
    ON quarantine_invalid_metrics(quarantine_timestamp);

-- The archive document id is stable across ETL retries and DAG replays.
ALTER TABLE quarantine_invalid_metrics ADD COLUMN IF NOT EXISTS source_id text;
CREATE UNIQUE INDEX IF NOT EXISTS quarantine_invalid_metrics_source_idx
    ON quarantine_invalid_metrics(source_id) WHERE source_id IS NOT NULL;

CREATE OR REPLACE VIEW facility_pue_daily AS
SELECT date_trunc('day', t.full_timestamp) AS day_utc,
       sum(f.total_it_power_kwh) AS total_it_power_kwh,
       sum(f.total_cooling_power_kwh) AS total_cooling_power_kwh,
       sum(f.total_facility_power_kwh) AS total_facility_power_kwh,
       sum(f.total_facility_power_kwh) / sum(f.total_it_power_kwh) AS pue_ratio
FROM fact_facility_power_hourly f JOIN dim_time t USING (time_key)
GROUP BY date_trunc('day', t.full_timestamp);

-- Same DDL as src/streaming/ddl.py (idempotent): lets Grafana query alerts before Spark's first run.
CREATE TABLE IF NOT EXISTS alert_hotspot (
    rack_id text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    avg_inlet_temp_c double precision NOT NULL,
    max_delta_t_c double precision NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rack_id, window_start)
);
ALTER TABLE alert_hotspot ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'ACTIVE'
    CHECK (status IN ('ACTIVE', 'RESOLVED'));
ALTER TABLE alert_hotspot ADD COLUMN IF NOT EXISTS resolved_at timestamptz;

CREATE TABLE IF NOT EXISTS streaming_rack_metrics (
    rack_id text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    avg_inlet_temp_c double precision NOT NULL,
    avg_outlet_temp_c double precision NOT NULL,
    delta_t_c double precision NOT NULL,
    avg_cpu_pct double precision,
    avg_mem_pct double precision,
    avg_fan_rpm double precision,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rack_id, window_start)
);
ALTER TABLE streaming_rack_metrics ADD COLUMN IF NOT EXISTS avg_cpu_pct double precision;
ALTER TABLE streaming_rack_metrics ADD COLUMN IF NOT EXISTS avg_mem_pct double precision;
ALTER TABLE streaming_rack_metrics ADD COLUMN IF NOT EXISTS avg_fan_rpm double precision;

CREATE TABLE IF NOT EXISTS streaming_pue (
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    total_it_kw double precision NOT NULL,
    total_cooling_kw double precision NOT NULL,
    pue_ratio double precision NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start)
);

CREATE TABLE IF NOT EXISTS device_last_seen (
    device_id text PRIMARY KEY,
    last_seen timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_device_heartbeat (
    device_id text NOT NULL,
    last_seen timestamptz,
    alert_time timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL CHECK (status IN ('SILENT', 'RECOVERED')),
    resolved_at timestamptz,
    PRIMARY KEY (device_id, alert_time)
);
CREATE UNIQUE INDEX IF NOT EXISTS alert_device_heartbeat_open_idx
    ON alert_device_heartbeat(device_id) WHERE status = 'SILENT';

-- Last completed backfill window; etl-bootstrap reads it so both cover the same UTC hours.
CREATE TABLE IF NOT EXISTS bootstrap_window (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    CHECK (window_start < window_end)
);
