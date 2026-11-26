-- Run against the configured MySQL master database. Safe to replay: existing
-- metadata and operator-adjusted thresholds remain unchanged.
CREATE TABLE IF NOT EXISTS master_racks (
    rack_id VARCHAR(16) PRIMARY KEY,
    room_name VARCHAR(64) NOT NULL,
    max_u_capacity SMALLINT UNSIGNED NOT NULL,
    target_temp_c DECIMAL(5,2) NOT NULL,
    rated_power_kw DECIMAL(8,2) NOT NULL,
    CONSTRAINT chk_master_rack_capacity CHECK (max_u_capacity > 0),
    CONSTRAINT chk_master_rack_power CHECK (rated_power_kw >= 0)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS master_devices (
    device_id VARCHAR(32) PRIMARY KEY,
    device_type VARCHAR(16) NOT NULL,
    rack_id VARCHAR(16) NULL,
    room_id VARCHAR(32) NULL,
    model_name VARCHAR(64) NOT NULL,
    u_position SMALLINT UNSIGNED NULL,
    rated_power_kw DECIMAL(8,2) NOT NULL,
    CONSTRAINT fk_master_device_rack FOREIGN KEY (rack_id)
        REFERENCES master_racks (rack_id) ON UPDATE CASCADE ON DELETE RESTRICT,
    CONSTRAINT chk_master_device_type CHECK (device_type IN ('server', 'pdu', 'crac')),
    CONSTRAINT chk_master_device_power CHECK (rated_power_kw >= 0)
) ENGINE=InnoDB;

-- One numerical threshold per device type and metric: power_kw has distinct
-- PDU and CRAC rows. Values within warning_min..warning_max are normal;
-- outside that band but within critical_min..critical_max need attention;
-- outside the critical band are physically invalid. Bounds are inclusive.
-- CRAC status is categorical ('RUNNING'), not a numeric threshold.
CREATE TABLE IF NOT EXISTS master_thresholds (
    device_type VARCHAR(16) NOT NULL,
    metric_name VARCHAR(32) NOT NULL,
    warning_min DECIMAL(10,2) NOT NULL,
    warning_max DECIMAL(10,2) NOT NULL,
    critical_min DECIMAL(10,2) NOT NULL,
    critical_max DECIMAL(10,2) NOT NULL,
    PRIMARY KEY (device_type, metric_name),
    CONSTRAINT chk_master_threshold_type CHECK (device_type IN ('server', 'pdu', 'crac')),
    CONSTRAINT chk_master_threshold_order CHECK (
        critical_min <= warning_min AND warning_min <= warning_max AND warning_max <= critical_max
    )
) ENGINE=InnoDB;

-- Fleet IDs and location match simulator.generator.build_fleet() exactly.
INSERT INTO master_racks (rack_id, room_name, max_u_capacity, target_temp_c, rated_power_kw) VALUES
    ('RACK-01', 'ROOM-MAIN', 42, 24.00, 25.00),
    ('RACK-02', 'ROOM-MAIN', 42, 24.00, 25.00),
    ('RACK-03', 'ROOM-MAIN', 42, 24.00, 25.00),
    ('RACK-04', 'ROOM-MAIN', 42, 24.00, 25.00)
ON DUPLICATE KEY UPDATE rack_id = rack_id;

INSERT INTO master_devices
    (device_id, device_type, rack_id, room_id, model_name, u_position, rated_power_kw) VALUES
    ('srv-r01-01', 'server', 'RACK-01', NULL, 'simulated-server', 1, 0.50),
    ('srv-r01-02', 'server', 'RACK-01', NULL, 'simulated-server', 2, 0.50),
    ('srv-r01-03', 'server', 'RACK-01', NULL, 'simulated-server', 3, 0.50),
    ('srv-r01-04', 'server', 'RACK-01', NULL, 'simulated-server', 4, 0.50),
    ('pdu-r01', 'pdu', 'RACK-01', NULL, 'simulated-pdu', NULL, 6.00),
    ('srv-r02-01', 'server', 'RACK-02', NULL, 'simulated-server', 1, 0.50),
    ('srv-r02-02', 'server', 'RACK-02', NULL, 'simulated-server', 2, 0.50),
    ('srv-r02-03', 'server', 'RACK-02', NULL, 'simulated-server', 3, 0.50),
    ('srv-r02-04', 'server', 'RACK-02', NULL, 'simulated-server', 4, 0.50),
    ('pdu-r02', 'pdu', 'RACK-02', NULL, 'simulated-pdu', NULL, 6.00),
    ('srv-r03-01', 'server', 'RACK-03', NULL, 'simulated-server', 1, 0.50),
    ('srv-r03-02', 'server', 'RACK-03', NULL, 'simulated-server', 2, 0.50),
    ('srv-r03-03', 'server', 'RACK-03', NULL, 'simulated-server', 3, 0.50),
    ('srv-r03-04', 'server', 'RACK-03', NULL, 'simulated-server', 4, 0.50),
    ('pdu-r03', 'pdu', 'RACK-03', NULL, 'simulated-pdu', NULL, 6.00),
    ('srv-r04-01', 'server', 'RACK-04', NULL, 'simulated-server', 1, 0.50),
    ('srv-r04-02', 'server', 'RACK-04', NULL, 'simulated-server', 2, 0.50),
    ('srv-r04-03', 'server', 'RACK-04', NULL, 'simulated-server', 3, 0.50),
    ('srv-r04-04', 'server', 'RACK-04', NULL, 'simulated-server', 4, 0.50),
    ('pdu-r04', 'pdu', 'RACK-04', NULL, 'simulated-pdu', NULL, 6.00),
    ('crac-01', 'crac', NULL, 'ROOM-MAIN', 'simulated-crac', NULL, 3.00),
    ('crac-02', 'crac', NULL, 'ROOM-MAIN', 'simulated-crac', NULL, 3.00)
ON DUPLICATE KEY UPDATE device_id = device_id;

-- Warning bands cover every clean simulator reading. Critical bands define
-- physically permissible sensor input, independent of normal operating range.
-- uptime_s is a cumulative counter: bounds only reject absurd values; resets are
-- detected by the ETL as a decrease between consecutive samples.
INSERT INTO master_thresholds
    (device_type, metric_name, warning_min, warning_max, critical_min, critical_max) VALUES
    ('server', 'cpu_pct', 20.00, 90.00, 0.00, 100.00),
    ('server', 'mem_pct', 30.00, 85.00, 0.00, 100.00),
    ('server', 'inlet_temp_c', 18.00, 24.00, 0.00, 60.00),
    ('server', 'outlet_temp_c', 30.00, 40.00, 0.00, 80.00),
    ('server', 'fan_rpm', 3000.00, 6000.00, 0.00, 20000.00),
    ('pdu', 'power_kw', 2.00, 6.00, 0.00, 50.00),
    ('pdu', 'current_a', 10.00, 26.00, 0.00, 200.00),
    ('pdu', 'voltage_v', 220.00, 240.00, 100.00, 300.00),
    ('crac', 'supply_temp_c', 16.00, 20.00, 0.00, 40.00),
    ('crac', 'power_kw', 1.50, 3.00, 0.00, 50.00),
    ('server', 'uptime_s', 0.00, 63072000.00, 0.00, 99999999.00)
ON DUPLICATE KEY UPDATE device_type = device_type;

-- Replay-safe migration of rows seeded before the 1.5-2.5 kW CRAC power profile.
-- Only rows still holding the old defaults change; operator-adjusted values stay.
UPDATE master_thresholds SET warning_min = 1.50, warning_max = 3.00
    WHERE device_type = 'crac' AND metric_name = 'power_kw'
      AND warning_min = 10.00 AND warning_max = 18.00;
UPDATE master_devices SET rated_power_kw = 3.00
    WHERE device_type = 'crac' AND rated_power_kw = 18.00;
