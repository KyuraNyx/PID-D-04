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
ALTER TABLE alert_hotspot ADD COLUMN IF NOT EXISTS avg_delta_t_c double precision;
ALTER TABLE alert_hotspot ADD COLUMN IF NOT EXISTS peer_avg_delta_t_c double precision;
ALTER TABLE alert_hotspot ADD COLUMN IF NOT EXISTS alert_reason text NOT NULL DEFAULT 'INLET'
    CHECK (alert_reason IN ('INLET', 'DELTA_T', 'INLET_AND_DELTA_T'));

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
