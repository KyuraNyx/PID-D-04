-- Kumpulan query analitik read-only untuk verifikasi Data Warehouse Topik 5 Varian A (PID-D-04).
-- File ini tidak dieksekusi oleh container schema-init saat startup.

-- 1. Rak paling bermasalah selama 7 hari terakhir (berdasarkan menit hotspot dan suhu inlet)
SELECT
    r.rack_id,
    COUNT(*) AS total_server_minutes,
    COUNT(*) FILTER (WHERE f.is_hotspot) AS hotspot_server_minutes,
    ROUND(AVG(f.avg_cpu_pct)::numeric, 2) AS avg_cpu_pct,
    ROUND(AVG(f.avg_inlet_temp_c)::numeric, 2) AS avg_inlet_temp_c,
    ROUND(MAX(f.avg_inlet_temp_c)::numeric, 2) AS max_inlet_temp_c
FROM fact_server_metrics f
JOIN dim_rack r ON r.rack_key = f.rack_key
GROUP BY r.rack_id
ORDER BY hotspot_server_minutes DESC, avg_inlet_temp_c DESC;

-- 2. Tren PUE per hari (dari view facility_pue_daily)
SELECT
    day_utc::date AS tanggal_utc,
    ROUND(total_it_power_kwh::numeric, 2) AS total_it_kwh,
    ROUND(total_cooling_power_kwh::numeric, 2) AS total_cooling_kwh,
    ROUND(total_facility_power_kwh::numeric, 2) AS total_facility_kwh,
    ROUND(pue_ratio::numeric, 4) AS pue_harian
FROM facility_pue_daily
ORDER BY day_utc ASC;

-- 3. Korelasi per jam antara beban CPU, suhu server, dan konsumsi daya fasilitas
SELECT
    t.full_timestamp AS jam_utc,
    ROUND(AVG(f.avg_cpu_pct)::numeric, 2) AS avg_cpu_pct,
    ROUND(AVG(f.avg_inlet_temp_c)::numeric, 2) AS avg_inlet_temp_c,
    ROUND(AVG(f.avg_outlet_temp_c)::numeric, 2) AS avg_outlet_temp_c,
    ROUND(p.total_it_power_kwh::numeric, 2) AS it_kwh,
    ROUND(p.total_facility_power_kwh::numeric, 2) AS facility_kwh,
    ROUND(p.pue_ratio::numeric, 4) AS pue_jam
FROM fact_server_metrics f
JOIN dim_time t ON t.time_key = f.time_key
JOIN fact_facility_power_hourly p ON p.time_key = f.time_key
GROUP BY t.full_timestamp, p.total_it_power_kwh, p.total_facility_power_kwh, p.pue_ratio
ORDER BY t.full_timestamp DESC
LIMIT 24;

-- 4. Rekapitulasi data kotor yang tertangkap pada tabel karantina ETL
SELECT
    error_category,
    COUNT(*) AS jumlah_terkarantina,
    MIN(quarantine_timestamp) AS pertama_tercatat,
    MAX(quarantine_timestamp) AS terakhir_tercatat
FROM quarantine_invalid_metrics
GROUP BY error_category
ORDER BY jumlah_terkarantina DESC;