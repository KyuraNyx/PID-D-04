# Laporan Akhir Proyek Pemrosesan dan Infrastruktur Data (PID) — Sistem Telemetri Data Center & Pipeline Analitik End-to-End

| Atribut | Keterangan |
|---|---|
| **Mata Kuliah** | Pemrosesan dan Infrastruktur Data (CCE61315) — Kelas D |
| **Institusi** | Fakultas Ilmu Komputer, Universitas Brawijaya |
| **Kelompok** | `PID-D-04` |
| **Topik** | Topik 5 Varian A — Data Center / Network Telemetry (Rak Server) |
| **Tanggal** | Desember 2026 |

### Anggota Kelompok & Pembagian Tanggung Jawab

| No. | Nama Lengkap | NIM | Fokus Peran & Komponen Utama |
|---|---|---|---|
| 1 | **Hayqal Husein Alhabsyi** | `245150301111027` | Arsitektur Pipeline End-to-End, Infrastruktur Docker Compose, Simulator Python & Injector Data Kotor, Ingestion (MQTT–Kafka Bridge & Archive MongoDB), Spark Structured Streaming & Watchdog, Airflow Batch ETL, serta Suite Pengujian Otomatis (`pytest`) |
| 2 | **Shakila Jaane Danish** | `245150300111028` | Visualisasi & Validasi Dashboard Real-Time Grafana (`dc-realtime`), Validasi Struktur Dashboard, serta Skenario Demo Real-Time (Hotspot & Heartbeat) |
| 3 | **Lionel Dmitri Siahaan** | `245150307111046` | Visualisasi Dashboard Historis 7 Hari Grafana (`dc-historical`), Query Analitik Data Warehouse, serta Evaluasi Tren PUE & Data Quality Historis |

---

## Bab 1 — Ringkasan Eksekutif

Proyek akhir ini mengimplementasikan pipeline pemrosesan data *end-to-end* berbasis *Lambda Architecture* hibrida (jalur *streaming* dan jalur *batch warehouse*) untuk pemantauan operasional ruang server (*data center*). Seluruh sistem berjalan secara lokal menggunakan orkestrasi Docker Compose tanpa ketergantungan pada layanan *cloud* berbayar sehingga mudah direproduksi ulang di lingkungan penguji.

Sistem menyimulasikan **22 perangkat IoT** (16 server fisik pada 4 rak, 4 *Power Distribution Unit* [PDU], dan 2 *Computer Room Air Conditioner* [CRAC]) dengan laju pengiriman real-time **~1 pesan/detik per perangkat**, disertai proses *backfill* deterministik **7 hari (168 jam UTC)** untuk kebutuhan analitik historis.

### Ringkasan Capaian Utama

1. **Pemenuhan Core Stack & Skala Minimum (100%):**
   - Seluruh **9 komponen core stack wajib** (*Simulator Python, Ingestion MQTT–Kafka Bridge + Kafka KRaft, Stream Processing Spark Structured Streaming, Raw Storage MongoDB, Master Data MySQL, Batch ETL Pandas + Data Quality, Orkestrasi Apache Airflow, Data Warehouse PostgreSQL Star Schema,* dan *Dashboard Grafana OSS*) beroperasi terintegrasi dalam **19 layanan Docker Compose** (12 layanan *runtime* dan 7 *init/one-shot jobs*).
2. **Penanganan Kualitas Data (*Data Quality*) — Recall 100,0%:**
   - Pipeline menangani **6 kategori anomali** (*out-of-range, missing/null, duplicate, inconsistent unit, counter reset,* dan *heartbeat dropout*) secara berlapis. Pada pengujian integrasi *end-to-end* terisolasi (`1.356` pesan uji pada jam `2026-01-15T10:00:00Z`), seluruh **`213/213`** injeksi data kotor dan *dropout* berhasil tertangkap (**recall `1,0` / `100,0%`**) dengan **`0` *false positive*** (*clean records wrongly quarantined* = `0`).
3. **Tantangan Signature — Deteksi Hotspot ASHRAE, PUE, dan Korelasi Beban:**
   - **Hotspot ASHRAE Real-Time:** Spark Structured Streaming mengevaluasi *sliding window* 5 menit (geser 1 menit) untuk memicu alert `INLET` (`> 27,0 °C`), `DELTA_T` absolut (`> 20,0 °C`) maupun relatif antar-rak (`> 5,0 °C` di atas rata-rata rak rekan), serta kombinasi `INLET_AND_DELTA_T`, lengkap dengan transisi otomatis siklus hidup `ACTIVE` ke `RESOLVED`.
   - **Perhitungan PUE:** Efisiensi energi data center tercatat konsisten pada rata-rata 7 hari sebesar **`1,3574`** (memasukkan faktor overhead non-CRAC `1,10×`), atau **`1,2340`** menurut rumus harfiah `(IT + pendingin) / IT`.
   - **Korelasi Beban Komputasi, Suhu & Daya:** Pada analisis historis 168 jam, beban CPU berkorelasi sangat kuat terhadap konsumsi daya IT per jam (**`r = 0,9998`**), daya fasilitas (**`r = 0,9998`**), suhu outlet server (**`r = 0,9995`**), dan suhu inlet (**`r = 0,9966`**).
4. **Rekayasa Keandalan, Pengujian Otomatis (Bonus) & Efisiensi Sumber Daya:**
   - Dilengkapi **96 kasus uji otomatis `pytest`** (90 tes unit—termasuk validasi konfigurasi dashboard Grafana—dan 6 tes integrasi *end-to-end*) yang seluruhnya lulus (**`96 passed`**).
   - Optimasi batas memori, *heap* JVM, cache WiredTiger, dan *pre-fetch* 11 berkas JAR Spark–Kafka ke dalam image Docker menekan pemakaian RAM *steady-state* seluruh 12 layanan *runtime* dari `3.917,7 MiB` (`3,83 GiB`, dengan puncak operasional hingga `~3,94 GiB`) menjadi **`3,49 GiB`** (`3.569,7 MiB`) dengan **`0` kegagalan OOM (`Exit 137`)**.

### Matriks Kepatuhan Kriteria Penerimaan (`TOPIK-5.md`)

| Kriteria Penerimaan (`TOPIK-5.md`) | Bukti Pemenuhan Implementasi | Rujukan di Laporan |
|---|---|---|
| **AC #1:** Minimal 20 perangkat dengan pola beban realistis dan minimal satu kejadian hotspot yang disimulasikan | 22 perangkat (`16` server, `4` PDU, `2` CRAC), model beban diurnal terpadu (`_diurnal_load`, `rack_load`), serta simulasi hotspot `INLET` (`RACK-02`) dan `DELTA_T` fan fault (`RACK-03`) | Bab 3.1, Bab 6.1, Bab 7 |
| **AC #2:** Tantangan signature (hotspot + PUE) berjalan secara streaming dan tampil di dashboard (serta korelasi CPU–suhu–daya) | Spark Streaming (`hotspot_v2`, `pue`) mengisi `alert_hotspot` & `streaming_pue`, divisualisasikan pada dashboard `dc-realtime` & `dc-historical` (termasuk Panel 7 & Panel 11 korelasi CPU–daya–suhu) | Bab 6.1–6.4 |
| **AC #3:** Warehouse dapat menjawab rak paling bermasalah selama 7 hari dan tren PUE per hari | Star Schema PostgreSQL + view `facility_pue_daily` mengidentifikasi `RACK-02` (`92,63%` kejadian hotspot 7 hari) dan tren PUE harian stabil rata-rata `1,3574` (`1,2340` harfiah) | Bab 4, Bab 7 |
| **AC #4:** *Counter reset*, satuan tidak konsisten, dan *heartbeat* hilang ditangani dan jumlahnya dilaporkan | Batch ETL Airflow & streaming watchdog menangani `counter_reset` (`39/39`), `inconsistent_unit` (`48/48`), `heartbeat_dropout` (`1/1`), beserta `out_of_range` (`44/44`), `missing` (`45/45`), dan `duplicate` (`36/36`) dengan recall total `213/213` (`100,0%`) | Bab 5 |

---

## Bab 2 — Arsitektur Sistem End-to-End

### 2.1 Diagram Alur Pipeline Data

Pipeline memisahkan jalur *ingestion* pesan mentah (*lossless archival*) dengan jalur analitik latensi rendah (*streaming*) dan jalur analitik historis tervalidasi (*batch warehouse*).

```mermaid
flowchart LR
    SIM["Python Simulator\n22 Perangkat + Dirty Injector\n+ Dropout Simulator"] -->|"MQTT QoS 1"| MQTT["Eclipse Mosquitto\nBroker :1883"]
    MQTT -->|"Subscribe datacenter/#"| BRIDGE["MQTT-Kafka Bridge\nrouter.py"]
    BRIDGE -->|"telemetry.servers\ntelemetry.pdus\ntelemetry.cracs"| KAFKA["Apache Kafka KRaft\n:9092 internal / :9094 host"]

    KAFKA -->|"Speed Layer"| SPARK["Spark Structured Streaming\nhotspot_v2, rack_minute_v2\npue, last_seen + watchdog"]
    SPARK -->|"Alert & Rolling PUE"| KAFKA_OUT["Kafka Output Topics\nalerts.hotspot\nalerts.heartbeat\ntelemetry.pue"]
    SPARK -->|"UPSERT / RESOLVE"| PG[("PostgreSQL 16\nStar Schema +\nTabel Streaming &\nKarantina")]

    KAFKA -->|"Batch Archival\nManual Commit"| ARCHIVE["Kafka Archive Consumer\narchive/main.py"]
    ARCHIVE -->|"Upsert Idempoten"| MONGO[("MongoDB 7.0\nraw_documents.\nraw_telemetry")]
    BACKFILL["Backfill 7 Hari\n168 Jam UTC Bersih"] -->|"Seed Raw & Fakta Awal"| MONGO
    BACKFILL --> PG

    MYSQL[("MySQL 8.4\nmaster_metadata\nracks, devices, thresholds")] -->|"Referensi & Batas Kritis"| AIRFLOW["Apache Airflow 2.x\nDAG warehouse_etl @hourly\n+ etl-bootstrap (Pandas)"]
    MONGO -->|"Ekstraksi Per Jam UTC"| AIRFLOW
    AIRFLOW -->|"Transaksi Atomik\nCOPY + Karantina"| PG

    PG -->|"SQL Provisioned"| GRAFANA["Grafana OSS 11.3.1\ndc-realtime & dc-historical\n:3000"]
```

### 2.2 Daftar Lengkap 19 Layanan Docker Compose

Seluruh komponen didefinisikan dalam `docker-compose.yml` pada jaringan internal `pid-infra-net` dengan mekanisme `healthcheck` dan ketergantungan startup (`depends_on`) agar urutan inisialisasi berlangsung deterministik.

#### A. Layanan Runtime (12 Service)

| No. | Nama Service | Teknologi / Peran | Port Host | Batas Memori (`mem_limit`) | Keterangan Konfigurasi |
|---|---|---|---|---|---|
| 1 | `mosquitto` | Eclipse Mosquitto `2.0.20` (Broker MQTT) | `127.0.0.1:1883` | `64m` | Healthcheck `mosquitto_sub $SYS/broker/uptime` |
| 2 | `kafka` | Apache Kafka `3.8.0` (mode KRaft) | `127.0.0.1:9094` | `768m` | `KAFKA_HEAP_OPTS=-Xmx512m -Xms256m`, 4 partisi default |
| 3 | `mongodb` | MongoDB `7.0` (*Raw Document Store*) | `127.0.0.1:27017` | `512m` | `--wiredTigerCacheSizeGB 0.25` |
| 4 | `mysql` | MySQL `8.4` (*Master Metadata*) | `127.0.0.1:3306` | `640m` | Menyimpan `master_racks`, `master_devices`, `master_thresholds` |
| 5 | `postgres` | PostgreSQL `16-alpine` (DW + Streaming + DB Airflow) | `127.0.0.1:5432` | `384m` | Menampung database `data_warehouse` dan `airflow` |
| 6 | `airflow-webserver` | Apache Airflow Web UI (`LocalExecutor`) | `127.0.0.1:8080` | `896m` | `AIRFLOW__WEBSERVER__WORKERS=2`, healthcheck HTTP `/health` |
| 7 | `airflow-scheduler` | Penjadwal DAG `warehouse_etl` (`@hourly`) | — | `896m` | Healthcheck CLI `SchedulerJob --local` |
| 8 | `hotspot` | PySpark `3.5.5` + OpenJDK 17 + Watchdog thread | — | `1024m` | `SPARK_DRIVER_MEMORY=512m`, 11 JAR offline di `/opt/spark-jars` |
| 9 | `bridge` | Python MQTT-to-Kafka Router (`bridge.main`) | — | `192m` | Menunggu `mosquitto`, `kafka`, dan `kafka-init` |
| 10 | `archive` | Python Kafka Consumer ke MongoDB (`archive.main`) | — | `192m` | *Manual offset commit* setelah `bulk_write` |
| 11 | `simulator` | Python Simulator 22 perangkat + Injector + Dropout | — | `192m` | Volume `simulator_output:/output` untuk ground truth |
| 12 | `grafana` | Grafana OSS `11.3.1` (*Auto-Provisioned*) | `127.0.0.1:3000` | `256m` | Akses anonim *Viewer* aktif, tema gelap, home `realtime.json` |

#### B. Layanan Inisialisasi & One-Shot Bootstrap (7 Service)

| No. | Nama Service | Peran & Urutan Eksekusi | Batas Memori |
|---|---|---|---|
| 13 | `kafka-init` | Membuat 6 topik Kafka (`KAFKA_TOPICS`) dengan 4 partisi, replikasi 1 secara idempoten setelah `kafka` sehat | — |
| 14 | `master-init` | Menjalankan `src/master/schema.sql` ke MySQL tanpa menimpa ambang batas yang diubah operator | — |
| 15 | `schema-init` | Menjalankan `src/warehouse/schema.sql` dan `src/streaming/schema.sql` ke PostgreSQL dengan `ON_ERROR_STOP=1` | — |
| 16 | `airflow-db-init` | Membuat database `airflow` di PostgreSQL apabila belum tersedia | — |
| 17 | `airflow-init` | Menjalankan `airflow db migrate` dan membuat user admin awal dari `.env` | `768m` |
| 18 | `backfill` | Mengisi 168 jam UTC bersih ke MongoDB & PostgreSQL lalu mencatat rentang di `bootstrap_window` | `512m` |
| 19 | `etl-bootstrap` | Menjalankan `python -m etl.pipeline bootstrap` merekonsiliasi seluruh jam pada `bootstrap_window` sebelum `airflow-scheduler` aktif | `768m` |

![Status 19 Layanan Docker Compose (docker compose ps -a)](src/docs/images/docker-compose-ps.jpg)
*Gambar 2.1 — Status eksekusi `docker compose ps -a` memperlihatkan seluruh 12 layanan runtime berstatus `Up`/`healthy` dan 7 init/one-shot job berakhir `Exited (0)`.*

### 2.3 Keputusan Arsitektur Utama

Desain arsitektur sistem dibangun di atas sembilan keputusan rekayasa utama berikut:

1. **Pemisahan Topik Kafka per Tipe Perangkat:** Memisahkan topik `telemetry.servers`, `telemetry.pdus`, dan `telemetry.cracs` di Kafka (serta me-key pesan dengan `device_id` dari topik MQTT) agar skema pembacaan Spark per tipe perangkat lebih sederhana dan *partition ordering* per perangkat terjaga.
2. **Backfill 7 Hari Langsung ke Raw Storage MongoDB & Warehouse:** *Backfill* historis 168 jam UTC menyisipkan dokumen raw dengan `_id` deterministik (`backfill:<device_id>:<timestamp>`) dan `partition=-1` langsung ke MongoDB serta mengisi tabel fakta awal agar dasbor historis langsung tersedia begitu stack menyala.
3. **Pencatatan Terpisah Ground Truth Data Kotor:** Payload telemetri yang dikirim ke MQTT tidak pernah diberi label anomali; seluruh catatan injeksi disimpan terpisah pada `dirty_injection_ground_truth.json` di volume terisolasi `simulator_output:/output` guna menjaga validitas evaluasi *blind*.
4. **Tabel Karantina PostgreSQL untuk Audit Trail Data Kotor:** Setiap record invalid dari jalur batch disimpan dalam `quarantine_invalid_metrics` (menyimpan `raw_payload` bertipe `TEXT`, `failure_reason`, `error_category`, dan `source_id` unik) untuk keperluan audit dan mencegah pengulangan baris saat DAG di-replay.
5. **Dua Granularitas Tabel Fakta pada Star Schema:** Memisahkan `fact_server_metrics` ber-grain 1 menit per server (untuk analisis granular rak dan korelasi termal) dengan `fact_facility_power_hourly` ber-grain 1 jam (untuk perhitungan PUE tingkat fasilitas).
6. **Auto-Provisioning Grafana Secara Deklaratif:** Konfigurasi *datasource* PostgreSQL dan JSON kedua dasbor (`dc-realtime` dan `dc-historical`) dipasang *read-only* di `/etc/grafana/provisioning` dan `/var/lib/grafana/dashboards` sehingga siap pakai tanpa klik manual.
7. **Orkestrasi Startup Docker Compose Menggunakan Healthcheck:** Menghilangkan *race condition* antar-kontainer memakai pola *healthcheck* dan kondisi `service_healthy` / `service_completed_successfully`.
8. **Penjadwalan Reguler Airflow dan Bootstrap Data Warehouse:** DAG `warehouse_etl` dijadwalkan `@hourly` (UTC) untuk setiap jam selesai dengan `catchup=False`, didampingi `etl-bootstrap` satu kali saat startup untuk menjamin konsistensi 168 jam histori.
9. **Pengujian Otomatis Pipeline & Kanal Alert:** Menyediakan suite pengujian otomatis penuh (`pytest`, 96 kasus uji unit dan integrasi E2E) sebagai komponen nilai tambah. *Catatan implementasi:* penerbitan alert dilakukan secara *real-time* ke topik Kafka (`alerts.hotspot` dan `alerts.heartbeat`) serta tabel PostgreSQL; integrasi *webhook* HTTP eksternal belum diimplementasikan di layanan `streaming/sink.py` dan diposisikan sebagai pengembangan lanjutan.

---

## Bab 3 — Armada Perangkat, Skema Pesan JSON & Master Metadata

### 3.1 Rincian 22 Perangkat Simulasi

Ruang server utama (`ROOM-MAIN`) memiliki 4 rak (`RACK-01` hingga `RACK-04`), masing-masing berkapasitas 42U dengan target suhu `24,00 °C` dan daya pengenal `25,00 kW`. Daftar armada terdefinisi konsisten pada `simulator.generator.build_fleet()` dan `src/master/schema.sql`:

| Tipe Perangkat | Jumlah | Pola `device_id` | Lokasi | Metrik yang Dikirim | Profil Nilai Bersih |
|---|---:|---|---|---|---|
| **Server** | 16 | `srv-r01-01` s/d `srv-r04-04` (4 per rak, U1–U4) | `RACK-01`..`RACK-04` | `cpu_pct`, `mem_pct`, `inlet_temp_c`, `outlet_temp_c`, `fan_rpm`, `uptime_s` | Inlet normal `18,0–24,0 °C` (surge `RACK-02`: `27,5–29,5 °C`), Outlet `30,0–40,0 °C`, CPU `20–90%` (surge `86–99%`), Fan `3.000–6.000 RPM` (gangguan kipas: `1.200–1.800 RPM`) |
| **PDU** | 4 | `pdu-r01` s/d `pdu-r04` (1 per rak) | `RACK-01`..`RACK-04` | `power_kw`, `current_a`, `voltage_v` | Daya `3,50–5,00 kW`, Arus `~14,6–22,7 A`, Tegangan `220,0–240,0 V` |
| **CRAC** | 2 | `crac-01`, `crac-02` | `ROOM-MAIN` | `supply_temp_c`, `power_kw`, `status` | Suhu suplai `16,0–20,0 °C`, Daya `1,50–2,50 kW`, Status `"RUNNING"` |

### 3.2 Pemetaan Topik MQTT ke Apache Kafka

`src/bridge/router.py` dan `src/constants.py` memetakan topik MQTT (`QoS 1`) ke topik Kafka dengan **mengekstrak `device_id` dari segmen terakhir topik MQTT** sebagai *Kafka message key*. Keputusan ini memastikan pesan *malformed* (yang tidak dapat di-parse JSON-nya) tetap terpartisi dengan benar dan diteruskan utuh (*byte-for-byte*) ke `archive`.

| Pola Topik MQTT | Topik Kafka Tujuan | Partisi | Key Pesan Kafka |
|---|---|---:|---|
| `datacenter/rack/{rack_id}/server/{device_id}` | `telemetry.servers` | 4 | `{device_id}` |
| `datacenter/rack/{rack_id}/pdu/{device_id}` | `telemetry.pdus` | 4 | `{device_id}` |
| `datacenter/facility/crac/{device_id}` | `telemetry.cracs` | 4 | `{device_id}` |
| *(Output Spark Streaming)* | `telemetry.pue`, `alerts.hotspot`, `alerts.heartbeat` | 4 | ISO window / `rack_id` / `device_id` |

### 3.3 Contoh Format JSON Payload Aktual

Berikut contoh payload yang dihasilkan `make_payload()` di `src/simulator/generator.py`:

#### 1. Payload Server (`datacenter/rack/RACK-01/server/srv-r01-01`)
```json
{
  "device_id": "srv-r01-01",
  "rack_id": "RACK-01",
  "device_type": "server",
  "timestamp": "2026-12-03T14:00:00Z",
  "metrics": {
    "cpu_pct": 78.4,
    "mem_pct": 71.2,
    "inlet_temp_c": 22.9,
    "outlet_temp_c": 36.8,
    "fan_rpm": 5020,
    "uptime_s": 29080800
  }
}
```

#### 2. Payload PDU (`datacenter/rack/RACK-01/pdu/pdu-r01`)
```json
{
  "device_id": "pdu-r01",
  "rack_id": "RACK-01",
  "device_type": "pdu",
  "timestamp": "2026-12-03T14:00:00Z",
  "metrics": {
    "power_kw": 4.72,
    "current_a": 20.5,
    "voltage_v": 230.2
  }
}
```

#### 3. Payload CRAC (`datacenter/facility/crac/crac-01`)
```json
{
  "device_id": "crac-01",
  "room_id": "ROOM-MAIN",
  "device_type": "crac",
  "timestamp": "2026-12-03T14:00:00Z",
  "metrics": {
    "supply_temp_c": 17.1,
    "power_kw": 2.2,
    "status": "RUNNING"
  }
}
```

#### Pemetaan Konvensi Skema terhadap Spesifikasi Umum `TOPIK-5.md`

| Aspek Skema | Contoh Umum di `TOPIK-5.md` | Implementasi Aktual `PID-D-04` | Alasan Desain |
|---|---|---|---|
| Kunci objek metrik | `"data"` | `"metrics"` | Memisahkan payload metrik numerik secara eksplisit dari metadata perangkat dan dipakai konsisten oleh simulator, Spark, serta ETL |
| Lokasi perangkat CRAC | `rack_id` | `"room_id": "ROOM-MAIN"` | CRAC melayani seluruh ruangan (bukan satu rak tunggal); skema `dim_device` memiliki constraint cek khusus untuk `crac` |
| Metrik kumulatif server | `errors`, `uptime_s` | `uptime_s` (detik sejak `2026-01-01T00:00:00Z`) | Mendukung deteksi `counter_reset` secara deterministik pada server |
| Metadata satuan tidak konsisten | — | Field opsional `"units": {"inlet_temp_c": "degF"}` | Memungkinkan injektor menyimulasikan satuan non-kanonis (`degF` / `W`) dan ETL mengauditnya sebagai `inconsistent_unit` |

### 3.4 Master Data & Ambang Batas di MySQL (`master_metadata`)

Database MySQL menampung 3 tabel referensi pada `src/master/schema.sql`:
1. **`master_racks`** (4 baris: `RACK-01` s/d `RACK-04`, `room_name='ROOM-MAIN'`, `max_u_capacity=42`, `target_temp_c=24.00`, `rated_power_kw=25.00`).
2. **`master_devices`** (22 baris: metadata perangkat lengkap dengan `u_position` dan `rated_power_kw` sebesar `0,50 kW` per server, `6,00 kW` per PDU, dan `3,00 kW` per CRAC).
3. **`master_thresholds`** (11 baris ambang batas *warning* dan *critical* yang dibaca oleh modul ETL Airflow saat validasi):

| `device_type` | `metric_name` | `warning_min` | `warning_max` | `critical_min` | `critical_max` | Keterangan |
|---|---|---:|---:|---:|---:|---|
| `server` | `cpu_pct` | `20,00` | `90,00` | `0,00` | `100,00` | Persentase utilisasi CPU |
| `server` | `mem_pct` | `30,00` | `85,00` | `0,00` | `100,00` | Persentase utilisasi memori |
| `server` | `inlet_temp_c` | `18,00` | `24,00` | `0,00` | `60,00` | Suhu udara masuk (°C) |
| `server` | `outlet_temp_c` | `30,00` | `40,00` | `0,00` | `80,00` | Suhu udara buang (°C) |
| `server` | `fan_rpm` | `3000,00` | `6000,00` | `0,00` | `20000,00` | Putaran kipas server (RPM) |
| `server` | `uptime_s` | `0,00` | `63072000,00` | `0,00` | `99999999,00` | Counter kumulatif waktu hidup (detik) |
| `pdu` | `power_kw` | `2,00` | `6,00` | `0,00` | `50,00` | Daya IT per rak (kW) |
| `pdu` | `current_a` | `10,00` | `26,00` | `0,00` | `200,00` | Arus listrik PDU (Ampere) |
| `pdu` | `voltage_v` | `220,00` | `240,00` | `100,00` | `300,00` | Tegangan listrik PDU (Volt) |
| `crac` | `supply_temp_c` | `16,00` | `20,00` | `0,00` | `40,00` | Suhu suplai pendingin (°C) |
| `crac` | `power_kw` | `1,50` | `3,00` | `0,00` | `50,00` | Daya unit pendingin CRAC (kW) |

---

## Bab 4 — Desain Data Warehouse (Star Schema) & Tabel Streaming

### 4.1 Star Schema Data Warehouse PostgreSQL (`src/warehouse/schema.sql`)

```mermaid
erDiagram
    dim_rack ||--o{ dim_device : "hosts"
    dim_rack ||--o{ fact_server_metrics : "aggregates"
    dim_device ||--o{ fact_server_metrics : "measures"
    dim_time ||--o{ fact_server_metrics : "hour_bucket"
    dim_time ||--|| fact_facility_power_hourly : "hourly_pue"

    dim_rack {
        bigint rack_key PK
        text rack_id UK
        text room_name
        integer max_u_capacity
        double target_temp_c
        double rated_power_kw
    }

    dim_device {
        bigint device_key PK
        text device_id UK
        text device_type
        bigint rack_key FK
        text room_name
        text model_name
        integer u_position
        double rated_power_kw
    }

    dim_time {
        bigint time_key PK
        timestamptz full_timestamp UK
        integer year
        integer month
        integer day
        integer hour
        integer day_of_week
        boolean is_weekend
    }

    fact_server_metrics {
        bigint fact_id PK
        bigint device_key FK
        bigint rack_key FK
        bigint time_key FK
        timestamptz minute_timestamp
        double avg_cpu_pct
        double avg_mem_pct
        double avg_inlet_temp_c
        double avg_outlet_temp_c
        double avg_fan_rpm
        boolean is_hotspot
    }

    fact_facility_power_hourly {
        bigint fact_id PK
        bigint time_key UK
        double total_it_power_kwh
        double total_cooling_power_kwh
        double total_facility_power_kwh
        double pue_ratio
    }
```

### 4.2 Penjelasan Tabel Warehouse, View & Tabel Pendukung

1. **Tabel Dimensi:**
   - `dim_rack` (4 baris) & `dim_device` (22 baris): Menggunakan *surrogate key* `IDENTITY` serta constraint domain ketat (misal CRAC wajib memiliki `rack_key IS NULL` dan `room_name IS NOT NULL`, sedangkan server/PDU wajib memiliki `rack_key IS NOT NULL`).
   - `dim_time` (1 baris per jam UTC): Divalidasi dengan `CHECK (full_timestamp = date_trunc('hour', full_timestamp))`, dilengkapi atribut `year`, `month`, `day`, `hour`, `day_of_week` (1–7 ISO), dan `is_weekend`.
2. **Tabel Fakta:**
   - `fact_server_metrics`: Ber-grain **1 baris per `(device_key, minute_timestamp)`** dengan `UNIQUE (device_key, minute_timestamp)` dan indeks di `time_key` serta `rack_key`. Mengagregasi seluruh sampel valid pada menit tersebut (`avg_cpu_pct`, `avg_mem_pct`, `avg_inlet_temp_c`, `avg_outlet_temp_c`, `avg_fan_rpm`, `is_hotspot`).
   - `fact_facility_power_hourly`: Ber-grain **1 baris per jam (`time_key UNIQUE`)**, menyimpan total energi IT (`kWh`), pendinginan CRAC (`kWh`), total daya fasilitas (`kWh`), dan `pue_ratio` dengan constraint `total_it_power_kwh > 0` dan `pue_ratio >= 1`.
3. **View `facility_pue_daily`:** Menghitung PUE harian secara akurat berdasarkan rasio total energi fasilitas harian dibagi total energi IT harian (`sum(total_facility_power_kwh) / sum(total_it_power_kwh)`), bukan rata-rata aritmetik PUE per jam.
4. **Tabel Audit & Kontrol Bootstrap:**
   - `quarantine_invalid_metrics`: Menyimpan `raw_payload` bertipe **`TEXT`** (bukan `JSONB`, sehingga JSON yang rusak sintaksnya tetap dapat diaudit), `failure_reason`, `error_category` (`malformed`, `out_of_range`, `missing`, `duplicate`, `inconsistent_unit`, `counter_reset`), dan `source_id` (indeks unik parsial `WHERE source_id IS NOT NULL`) guna menjamin idempotensi saat replay DAG.
   - `bootstrap_window`: Tabel *singleton* yang mencatat batas `[window_start, window_end)` dari eksekusi `backfill` agar `etl-bootstrap` merekonsiliasi rentang waktu yang persis sama.

> **Catatan Teknis Perbedaan Grain `is_hotspot`:** Pada tabel fakta historis `fact_server_metrics`, kolom `is_hotspot` dievaluasi pada grain **1 menit per server** (`avg_inlet_temp_c > 27,0` atau `max_delta_t > 20,0`), sehingga satu blok surge 5 menit pada 1 rak (4 server × 5 menit) menyumbang `20` baris *server-menit*. Sebaliknya, pada jalur *streaming* (`alert_hotspot`), deteksi dievaluasi pada **window geser 5 menit per rak** termasuk perbandingan Delta-T relatif antar-rak.
>
> **Keselarasan terhadap Saran Star Schema `TOPIK-5.md`:** Desain `3` tabel dimensi (`dim_rack`, `dim_device`, `dim_time`) dan `2` tabel fakta (`fact_server_metrics`, `fact_facility_power_hourly`) telah memenuhi ketentuan minimal Star Schema (minimal 1 tabel fakta dan 3 tabel dimensi). Sementara itu, pencatatan alert (`fact_alert` dan `dim_alert_type` pada saran umum `TOPIK-5.md`) sengaja ditempatkan pada tabel operasional *streaming* (`alert_hotspot` dan `alert_device_heartbeat`) agar siklus *upsert/resolve* berlatensi detik tetap terpisah bersih dari siklus muat *batch* `@hourly` Airflow.

![Verifikasi Kueri Tabel Warehouse PostgreSQL](src/docs/images/sql-warehouse-quarantine-pue.png)
*Gambar 4.1 — Hasil kueri `psql` pada PostgreSQL Data Warehouse: jumlah baris `fact_server_metrics` (`161.436`), distribusi kategori `quarantine_invalid_metrics`, dan ringkasan `facility_pue_daily` (`1,3513–1,3574`).*

### 4.3 Tabel Streaming Operasional (`src/streaming/schema.sql`)

| Tabel | Primary Key | Fungsi Utama |
|---|---|---|
| `alert_hotspot` | `(rack_id, window_start)` | Menyimpan event hotspot ASHRAE real-time, `alert_reason` (`INLET`, `DELTA_T`, `INLET_AND_DELTA_T`), `avg_delta_t_c`, `peer_avg_delta_t_c`, serta status lifecycle `ACTIVE` / `RESOLVED` dan `resolved_at` |
| `streaming_rack_metrics` | `(rack_id, window_start)` | Agregat *tumbling window* 1 menit per rak (inlet, outlet, delta-T, CPU, RAM, fan RPM) untuk grafik real-time |
| `streaming_pue` | `window_start` | Nilai PUE berjalan 5 menit geser 1 menit beserta `total_it_kw` dan `total_cooling_kw` |
| `device_last_seen` | `device_id` | Timestamp `last_seen` terbaru per perangkat (dibatasi `LEAST(..., now())` & `GREATEST(...)` agar replay histori tidak memicu false alarm) |
| `alert_device_heartbeat` | `(device_id, alert_time)` | Mencatat perangkat yang senyap `> 2 menit` (`SILENT`) dan otomatis ditutup (`RECOVERED` + `resolved_at`) oleh `watchdog.py`; indeks unik parsial mencegah baris `SILENT` ganda terbuka |

![Verifikasi MySQL master_devices serta Tabel Streaming Hotspot & Heartbeat](src/docs/images/sql-mysql-streaming-alerts.jpg)
*Gambar 4.2 — Kueri verifikasi MySQL `master_devices` (`2` CRAC, `4` PDU, `16` server) serta tabel streaming PostgreSQL `alert_hotspot` (`RACK-02 INLET ACTIVE`, `RACK-03 DELTA_T RESOLVED`) dan `alert_device_heartbeat` (`srv-r03-04 RECOVERED`).*

---

## Bab 5 — Strategi & Hasil Evaluasi Data Quality

### 5.1 Arsitektur Injeksi Terkontrol & Penanganan Berlapis

Simulator menyisipkan data kotor secara acak namun teraudit pada laju default **`DIRTY_RATE = 0,05` (5%)** melalui `src/simulator/injector.py`, serta simulasi perangkat putus sinyal melalui `src/simulator/main.py`:

| Kategori Anomali | Mekanisme Injeksi di Simulator | Mekanisme Deteksi & Penanganan di Pipeline |
|---|---|---|
| **`out_of_range`** | Mengganti nilai metrik dengan nilai mustahil fisik (`cpu_pct = 150`, `mem_pct = 150`, `inlet_temp_c = 125.0`, `outlet_temp_c = 125.0`, `fan_rpm = -100`, `power_kw = -5.0`, `current_a = -20.0`, `voltage_v = -20.0`, `supply_temp_c = 125.0`) | **Streaming:** Disaring oleh predikat batas fisik Spark (`valid_server_metrics`, `pue_windows`) agar agregasi real-time tidak tercemar. **Batch ETL:** Ditolak terhadap `master_thresholds.critical_min..critical_max` (`OUT_OF_RANGE:<metric>`) lalu masuk ke `quarantine_invalid_metrics`. |
| **`missing`** | Menyetel salah satu metrik menjadi `null` (50%) atau menghapus field tersebut dari objek `metrics` (50%) | **Batch ETL:** Validasi skema wajib (`REQUIRED[kind]`) dan pengecekan tipe numerik/non-boolean (`MISSING_METRIC:<metric>`) mengarahkan baris ke karantina. |
| **`duplicate`** | Mengirim ulang salinan payload identik (`device_id` + `timestamp` sama) dengan jeda acak `0,05–0,9 detik` | **Batch ETL:** Setelah diurutkan menurut `source_id`, `frame.duplicated(subset=["device_id", "timestamp"], keep="first")` mempertahankan sampel pertama dan memindahkan salinan (`DUPLICATE_DEVICE_TIMESTAMP`) ke karantina. |
| **`inconsistent_unit`** | Mengonversi nilai suhu ke `degF` atau daya ke `W` dan menambahkan metadata `"units": {metric: unit}` | **Batch ETL:** Memeriksa kecocokan terhadap `CANONICAL_UNITS` (`degC`, `kW`); perbedaan satuan ditolak dengan `INCONSISTENT_UNIT:<metric>` dan masuk karantina. |
| **`counter_reset`** | Menyetel ulang nilai kumulatif `uptime_s` server menjadi `0` | **Batch ETL:** Fungsi `counter_resets()` mendeteksi `uptime_s == 0` (termasuk di awal jam) atau nilai `uptime_s < previous` pada seri terurut per `device_id`, lalu mengarantina sampel reset (`COUNTER_RESET`) tanpa menandai sampel-sampel normal setelah reboot. |
| **`malformed`** *(ETL Guard)* | Payload non-UTF8, JSON rusak, objek non-dict, atau topik Kafka tidak sesuai `TOPIC_MAP` | **Archive:** Disimpan utuh sebagai `Binary` di MongoDB. **Batch ETL:** `_parse_payload` & `_validate_identity` mengarantina dengan kategori `malformed`. |
| **`heartbeat_dropout`** | Menghentikan pengiriman pesan untuk `SIM_DROPOUT_DEVICE` (default `srv-r03-04`, interval `1800 s` / demo `300 s`, durasi `150 s`) | **Streaming Watchdog (`watchdog.py`):** Thread daemon mengecek `device_last_seen` tiap `15 detik`. Jika senyap `> 2 menit`, menulis `SILENT` ke `alert_device_heartbeat` & Kafka `alerts.heartbeat`; saat pesan kembali masuk, otomatis memperbarui status menjadi `RECOVERED`. |

Seluruh aktivitas injeksi dicatat secara atomik (tulis file `.tmp` lalu *atomic replace*) ke `dirty_injection_ground_truth.json` di named volume `simulator_output:/output`.

### 5.2 Hasil Evaluasi Data Quality: Disisipkan vs Tertangkap

#### A. Uji Integrasi End-to-End Terisolasi (`output/integration_test_report.json`)

Pengujian otomatis pada `src/tests/test_pipeline.py` (dijalankan dan diverifikasi pada `2026-12-03T17:30:11Z`) menyuntikkan lalu lintas sintetis selama 60 detik (`DIRTY_RATE = 0,15`) pada jam uji terisolasi `2026-01-15T10:00:00Z` melalui jalur penuh **Simulator/Publisher -> MQTT Mosquitto -> Bridge -> Kafka -> Archive MongoDB / Spark Streaming -> Airflow/ETL -> PostgreSQL**, lalu membandingkan hasil karantina dan alert terhadap *ground truth*:

| Kategori Data Kotor | Jumlah Disisipkan | Jumlah Tertangkap | Recall | Catatan Penanganan Terukur |
|---|---:|---:|---:|---|
| **`out_of_range`** | 44 | 44 | **100,0%** | Terdeteksi melampaui batas `critical_min..critical_max` MySQL |
| **`missing`** | 45 | 45 | **100,0%** | Terdeteksi melalui pemeriksaan kelengkapan & tipe field `REQUIRED` |
| **`duplicate`** | 36 | 36 | **100,0%** | Terdeteksi pada deduplikasi `(device_id, timestamp)` |
| **`inconsistent_unit`** | 48 | 48 | **100,0%** | Terdeteksi via validasi `CANONICAL_UNITS` terhadap field `"units"` |
| **`counter_reset`** | 39 | 39 | **100,0%** | Terdeteksi via `uptime_s == 0` atau penurunan monotonik |
| **`heartbeat_dropout`** | 1 | 1 | **100,0%** | Perangkat `srv-test-hb` terdeteksi `SILENT` (1) dan pulih `RECOVERED` (1) di PostgreSQL serta Kafka `alerts.heartbeat` |
| **Total Keseluruhan** | **213** | **213** | **100,0%** | Total pesan uji: `1.356` pesan; Target recall `>= 95%` terpenuhi; **0** *clean records wrongly quarantined* |

![Hasil Output output/integration_test_report.json](src/docs/images/integration-test-report.png)
*Gambar 5.1 — Cuplikan berkas `output/integration_test_report.json` yang mencatat `1.356` pesan uji dengan `213/213` data kotor tertangkap (`recall = 1,0` / `100%`).*

#### B. Audit Injeksi Jangka Panjang Simulator Berjalan (`output/dirty_injection_ground_truth.json`)

Pada log *ground truth* kumulatif (*resumed*) simulator yang beroperasi dengan konfigurasi standar `DIRTY_RATE = 0,05` sejak `2026-11-23T18:29:57Z`, tercatat **`836.016`** total pesan yang dibangkitkan dengan **`41.810`** kejadian injeksi payload (`5,001%`, sesuai akurat dengan parameter `0,05`). Tiga kategori awal aktif sejak awal pencatatan log, sedangkan `counter_reset` dan `inconsistent_unit` mulai aktif pada `2026-11-26T01:17:39Z`:

| Jenis Injeksi | Jumlah Injeksi | Pangsa Terhadap Total Injeksi | Penjelasan Proporsi |
|---|---:|---:|---|
| `out_of_range` | `11.159` | `26,69%` | Aktif sejak awal log (`2026-11-23`) dan berlaku pada seluruh 22 perangkat |
| `missing` | `11.189` | `26,76%` | Aktif sejak awal log (`2026-11-23`) dan berlaku pada seluruh 22 perangkat |
| `duplicate` | `11.260` | `26,93%` | Aktif sejak awal log (`2026-11-23`) dan berlaku pada seluruh 22 perangkat |
| `inconsistent_unit` | `4.839` | `11,57%` | Mulai aktif `2026-11-26`; berlaku pada seluruh 22 perangkat (setiap tipe perangkat memiliki metrik di `UNIT_CONVERSIONS`) |
| `counter_reset` | `3.363` | `8,04%` | Mulai aktif `2026-11-26`; hanya berlaku pada 16 perangkat bertipe `server` yang memiliki metrik `uptime_s` (rasio `3.363 / 4.839 = 0,695`, selaras dengan proporsi `16 / 22 = 0,727`) |
| **Total Injeksi Payload** | **`41.810`** | **100,0%** | — |

---

## Bab 6 — Tantangan Signature: Hotspot ASHRAE, PUE & Visualisasi Dashboard

### 6.1 Deteksi Hotspot ASHRAE Real-Time (`src/streaming/rules.py` & `main.py`)

Mengacu pada *ASHRAE Thermal Guidelines* Kelas A1 (batas rekomendasi suhu inlet $\le 27,0\ ^\circ\text{C}$) serta kriteria deteksi diferensial pada `TOPIK-5.md`, query Spark `hotspot_v2` mengagregasi telemetri server bersih ke dalam **window geser 5 menit dengan pergeseran 1 menit** (*watermark* 5 menit, mode `update`).

Suatu window rak memicu alert apabila memenuhi salah satu atau kedua kondisi berikut:
1. **Pelanggaran Suhu Inlet (`INLET`):** `avg_inlet_temp_c > 27,0 °C`.
2. **Pelanggaran Delta-T (`DELTA_T`):**
   - Batas absolut: `max(outlet_temp_c - inlet_temp_c) > 20,0 °C`, **ATAU**
   - Batas relatif antar-rak: `avg_delta_t_c - peer_avg_delta_t_c > 5,0 °C`, di mana `peer_avg_delta_t_c` adalah rata-rata `avg_delta_t_c` seluruh rak rekan pada `window_start` yang sama.
3. **Pelanggaran Gabungan (`INLET_AND_DELTA_T`):** Kedua kondisi di atas terpenuhi bersamaan.

#### Mekanisme Lifecycle `ACTIVE` -> `RESOLVED` & Bukti Uji Live
- Fungsi `hotspot_actions()` memproses setiap *micro-batch* secara terurut menurut `(window_start, rack_id)`. Ketika suatu rak membaik (tidak lagi melanggar ambang), `RESOLVE_ALERTS` memperbarui baris `ACTIVE` yang lebih awal atau sama dengan window sehat tersebut menjadi `RESOLVED` dengan mengisi kolom `resolved_at = now()`, dan menerbitkan event `RESOLVED` ke Kafka `alerts.hotspot`.
- Pengiriman ke Kafka (`publish(events)`) dijalankan **di dalam blok transaksi PostgreSQL sebelum `commit`**, memastikan kontrak *at-least-once* atomik: kegagalan Kafka men-rollback transaksi DB sehingga retry Spark tidak kehilangan event `RESOLVED`.
- **Verifikasi Empiris `DELTA_T` Relatif (`FAN_FAULT_EVERY=1`, `RACK-03`):** Saat gangguan kipas diaktifkan pada `RACK-03`, `fan_rpm` turun menjadi `1.492–1.531 RPM`, `inlet` terjaga di `19,19–19,20 °C`, `outlet` naik ke `38,83–38,85 °C`, dan `avg_delta_t_c` mencapai `19,65 °C` (`max_delta_t_c = 19,90 °C <= 20,0 °C`) sementara rata-rata rak rekan hanya `13,88 °C` (selisih `+5,77 °C > 5,0 °C`). PostgreSQL `alert_hotspot` mencatat 6 baris `ACTIVE` dengan `alert_reason = 'DELTA_T'` dan Kafka `alerts.hotspot` menerima payload yang sesuai.
- **Verifikasi Empiris Transisi `ACTIVE` -> `RESOLVED` (`HPC_SURGE_EVERY=2`, `FAN_FAULT_EVERY=2`):** Setelah mengamati 2 blok siklus 5 menit (`> 11` menit uji live), tabel `alert_hotspot` mencatat `44` baris `RACK-02 (INLET)` dan `40` baris `RACK-03 (DELTA_T)` yang sukses bertransisi menjadi `RESOLVED` dengan timestamp `resolved_at` terisi, sementara `5` baris terbaru `RACK-03` berstatus `ACTIVE` (menampilkan `"-"` di Panel 9 Grafana).

![Agregasi Alert Hotspot, Heartbeat & Karantina Live di PostgreSQL](src/docs/images/sql-live-alerts-quarantine.png)
*Gambar 6.1 — Rekap kueri langsung pada PostgreSQL: `alert_hotspot` (`3` `ACTIVE DELTA_T`, `41` `RESOLVED DELTA_T`, `51` `RESOLVED INLET`), `alert_device_heartbeat` (`14` `RECOVERED`), eksekusi `run_hour()`, serta distribusi `quarantine_invalid_metrics`.*

### 6.2 Perhitungan Metrik PUE (Rolling 5-Menit, Per Jam, dan Harian)

Pada `src/constants.py`, `src/streaming/rules.py`, `src/etl/pipeline.py`, dan `src/simulator/backfill_7days.py`, perhitungan *Power Usage Effectiveness* (PUE) menerapkan faktor overhead fasilitas non-CRAC sebesar 10% (`FACILITY_OVERHEAD_FACTOR = 1.10`) untuk merepresentasikan beban kelistrikan tambahan di luar pendingin CRAC:

$$\text{PUE}_{\text{implementasi}} = \frac{1{,}10 \times (\text{Daya IT} + \text{Daya Pendingin CRAC})}{\text{Daya IT}}$$

Sebagai transparansi terhadap rumus harfiah pada `TOPIK-5.md`:

$$\text{PUE}_{\text{harfiah}} = \frac{\text{Daya IT} + \text{Daya Pendingin CRAC}}{\text{Daya IT}}$$

Kedua versi dihitung dari komponen yang tersimpan utuh di tabel `fact_facility_power_hourly` (`total_it_power_kwh` dan `total_cooling_power_kwh`). Pemakaian faktor `1,10×` dijaga konsisten di seluruh lapisan (*streaming*, *batch ETL*, *backfill*, *dashboard*, dan *unit tests*) untuk merepresentasikan beban fasilitas tambahan seperti pencahayaan, UPS *loss*, dan distribusi daya (selisih konstan tepat $+10\%$: rata-rata 7 hari `1,3574` vs `1,2340` harfiah).

Selain itu, terdapat perlindungan pembagian nol (*zero-division guard*): `rolling_pue()` melempar `ValueError` jika `total_it_kw <= 0`, `pue_windows` Spark memfilter `total_it_kw > 0`, dan `load_hour()` di ETL batch melewatkan serta menghapus baris jam jika `it_kwh <= 0` agar konsisten dengan `CHECK (total_it_power_kwh > 0)` pada PostgreSQL.

### 6.3 Korelasi Beban CPU terhadap Suhu dan Daya

Untuk memenuhi kriteria penerimaan pada `TOPIK-5.md` (*"Korelasi beban CPU dengan suhu dan daya ditampilkan di dashboard historis"*), `src/simulator/generator.py` menggunakan model beban terpadu `_diurnal_load()` (gelombang kosinus 24 jam yang memuncak pada `14:00 UTC`) dan `rack_load()` sebagai penggerak bersama bagi `cpu_pct`, `inlet_temp_c`, `outlet_temp_c`, `fan_rpm`, `pdu.power_kw`, dan `crac.power_kw`.

Tabel berikut memperlihatkan dampak perbaikan korelasi model pada dataset historis 168 jam:

| Pasangan Variabel | Korelasi Sebelum Kalibrasi Model | Korelasi Sesudah Kalibrasi Model (168 Jam) |
|---|---:|---:|
| `corr(cpu, outlet_temp_c)` — *level menit* (`n = 161.280`) | `0,1385` | **`0,9653`** |
| `corr(cpu, inlet_temp_c)` — *level menit* (`n = 161.280`) | `0,2351` | **`0,8383`** |
| `corr(cpu, delta_t)` — *level menit* (`n = 161.280`) | `-0,1013` | **`0,6664`** |
| `corr(avg_cpu, total_it_power_kwh)` — *level jam* (`n = 168`) | `0,1006` | **`0,9998`** |
| `corr(avg_cpu, total_facility_power_kwh)` — *level jam* (`n = 168`) | `0,1052` | **`0,9998`** |
| `corr(avg_cpu, avg_outlet_temp_c)` — *level jam* (`n = 168`) | — | **`0,9995`** |
| `corr(avg_cpu, avg_inlet_temp_c)` — *level jam* (`n = 168`) | — | **`0,9966`** |
| `corr(avg_cpu, pue_ratio)` — *level jam* (`n = 168`) | — | **`0,9930`** |

### 6.4 Dashboard Grafana Auto-Provisioned

#### A. Dashboard Real-Time (`dc-realtime` — `Data Center - Real-Time Telemetry`, Refresh `5s`)

| ID | Tipe Panel | Judul Panel | Sumber Data & Fungsi |
|---:|---|---|---|
| 1 | `stat` | ASHRAE Hotspot Status (`alert_hotspot`, 10 menit terakhir) | Status ringkas hotspot aktif dalam 10 menit terakhir |
| 2 | `gauge` | Suhu Inlet Rata-rata (menit terakhir) | Gauge suhu inlet fasilitas dari `streaming_rack_metrics` |
| 3 | `gauge` | Delta-T Rata-rata (outlet − inlet) | Gauge selisih suhu udara keluar dan masuk |
| 4 | `bargauge` | Suhu Inlet & Outlet per Rack (menit terakhir) | Perbandingan cepat suhu antar-4 rak (difilter `$rack`) |
| 5 | `status-history` | Heatmap Termal Rack | Timeline status inlet per rak (hijau `<27 °C`, kuning `27–30 °C`, merah `>30 °C`) |
| 6 | `timeseries` | CPU (%) per Rack (rata-rata 1 menit) | Tren utilisasi CPU per rak secara real-time |
| 7 | `timeseries` | Memori / RAM (%) per Rack (rata-rata 1 menit) | Tren utilisasi RAM per rak secara real-time |
| 8 | `timeseries` | Fan RPM per Rack (rata-rata 1 menit) | Memperlihatkan penurunan drastis RPM kipas saat terjadi *fan fault* |
| 9 | `table` | Daftar Alert ASHRAE Hotspot (`alert_hotspot`, terbaru) | Menampilkan `Status` berwarna (merah `ACTIVE`, hijau `RESOLVED`), alasan alert (`INLET`/`DELTA_T`), Delta-T vs Peer, serta kolom `Resolved` bernilai `"-"` saat masih NULL |
| 10 | `gauge` | PUE Real-Time (`streaming_pue`, window 5 menit) | Nilai PUE berjalan saat ini |
| 11 | `timeseries` | Tren PUE (`streaming_pue`) | Grafik deret waktu PUE window 5 menit |
| 12 | `table` | Alert Heartbeat Perangkat Senyap (`alert_device_heartbeat`) | Daftar perangkat yang senyap `> 2 menit` (`SILENT` / `RECOVERED`) |

![Grafana Real-Time: Status Hotspot & Suhu Rack](src/docs/images/grafana-realtime-overview.jpg)
*Gambar 6.2a — Panel status ASHRAE Hotspot aktif, gauge suhu inlet fasilitas (`23,5 °C`), Delta-T rata-rata (`12,9 °C`), dan bar gauge per rak (`RACK-02` inlet `28,4 °C` / outlet `40,0 °C`).*

![Grafana Real-Time: Heatmap Termal, CPU, RAM & Fan RPM](src/docs/images/grafana-realtime-metrics.jpg)
*Gambar 6.2b — Heatmap termal inlet per rak (`RACK-02` kuning `27–30 °C` berkala) beserta tren CPU, memori, dan penurunan drastis `Fan RPM` pada `RACK-03`.*

![Grafana Real-Time: Daftar Alert ASHRAE Hotspot](src/docs/images/grafana-realtime-alerts.jpg)
*Gambar 6.2c — Tabel lifecycle alert ASHRAE Hotspot menampilkan status `ACTIVE` (`RACK-02`, `INLET`) serta `RESOLVED` (`RACK-03`, `DELTA_T`).*

![Grafana Real-Time: PUE & Heartbeat Watchdog](src/docs/images/grafana-realtime-pue-heartbeat.jpg)
*Gambar 6.2d — PUE real-time (`1,36`), tren PUE 5-menitan, dan tabel Heartbeat Watchdog (`srv-r03-04` berstatus `SILENT` hingga `RECOVERED`).*

#### B. Dashboard Historis 7 Hari (`dc-historical` — `Data Center - Historical Analytics (7 Hari)`, Refresh `1m`)

| ID | Tipe Panel | Judul Panel | Sumber Data & Fungsi |
|---:|---|---|---|
| 1 | `timeseries` | PUE per Jam (7 hari) | Tren `pue_ratio` dari `fact_facility_power_hourly` |
| 2 | `stat` | PUE Rata-rata Periode | Ringkasan rata-rata PUE periode terpilih |
| 3 | `barchart` | PUE Harian (7 hari) | Perbandingan PUE per hari dari view `facility_pue_daily` |
| 4 | `timeseries` | Beban Daya IT vs Pendingin CRAC (kWh per jam) | Perbandingan energi IT vs pendingin per jam |
| 5 | `heatmap` | Heatmap Beban Daya IT (kWh) | Distribusi intensitas beban IT berdasarkan jam |
| 6 | `heatmap` | Heatmap Beban Daya Pendingin CRAC (kWh) | Distribusi beban daya pendingin CRAC berdasarkan jam |
| 7 | `timeseries` | Korelasi Beban CPU vs Daya IT & Fasilitas (per jam) | Dual-axis `kWh` vs `%` CPU untuk memvisualisasikan keterkaitan daya dan komputasi |
| 11 | `timeseries` | Korelasi Beban CPU vs Suhu Server (per jam) | Dual-axis `°C` (Inlet, Outlet, Delta-T) vs `%` CPU pada periode 7 hari |
| 8 | `table` | Rack Paling Bermasalah (hotspot per rack) | Peringkat jumlah kejadian hotspot 7 hari per rak |
| 9 | `barchart` | Data Kotor Tertangkap per Kategori | Agregasi jumlah record di `quarantine_invalid_metrics` per `error_category` |
| 10 | `table` | Audit Data Quality — Karantina | Daftar log detail record invalid beserta `failure_reason` dan payload mentahnya |

![Grafana Historical: PUE & Beban Daya IT vs CRAC](src/docs/images/grafana-historical-pue.jpg)
*Gambar 6.3a — Tren PUE per jam 7 hari, rata-rata periode (`1,357`), PUE harian (`1,353–1,361`), serta perbandingan beban daya IT (`18,83 kWh`) dan pendingin CRAC (`4,55 kWh`).*

![Grafana Historical: Heatmap Beban Daya & Korelasi CPU](src/docs/images/grafana-historical-correlation.jpg)
*Gambar 6.3b — Heatmap intensitas daya IT/CRAC dan grafik dual-axis korelasi beban CPU terhadap konsumsi daya fasilitas serta suhu server per jam.*

![Grafana Historical: Peringkat Rack Bermasalah & Audit Karantina](src/docs/images/grafana-historical-quarantine.jpg)
*Gambar 6.3c — Peringkat rak paling bermasalah (`RACK-02` `7.620` menit hotspot) dan audit karantina data kotor (`quarantine_invalid_metrics`).*

#### C. Orkestrator Batch ETL (Apache Airflow — DAG `warehouse_etl`)

![Apache Airflow Web UI: DAG warehouse_etl](src/docs/images/airflow-warehouse-dag.png)
*Gambar 6.4 — Antarmuka Apache Airflow (`127.0.0.1:8080`) menampilkan DAG `warehouse_etl` berjadwal `@hourly` dalam keadaan aktif dan riwayat run sukses.*

---

## Bab 7 — Analisis & Temuan Berbasis Data (Historis 7 Hari)

Analisis berikut diekstrak secara deterministik dari jendela data historis **7 hari penuh (`2026-11-27T00:00:00Z` s/d `2026-12-04T00:00:00Z`, 168 jam UTC)** yang identik dengan hasil pemuatan *backfill* ke PostgreSQL (`221.760` dokumen raw MongoDB, `161.280` baris `fact_server_metrics` atau `40.320` baris/rak, serta `168` baris `fact_facility_power_hourly`).

### Temuan 1 — Konsentrasi Hotspot Termal Ekstrem pada Rak HPC (`RACK-02` = 92,63% Total Kejadian Hotspot)

Berdasarkan agregasi 7 hari pada seluruh 16 server (`8.140` kejadian *server-menit* hotspot dari total `161.280` sampel, atau `5,05%` keseluruhan waktu operasional server):

| Rak | Jumlah Sampel | Rata-rata CPU | Rata-rata Memori | Rata-rata Inlet (Maks) | Rata-rata Outlet | Rata-rata Delta-T (Maks) | Rata-rata Fan | Kejadian Hotspot (Server-Menit) | Pangsa Hotspot |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`RACK-01`** | `40.320` | `55,15%` | `57,55%` | `21,03 °C` (`27,6 °C`) | `33,45 °C` | `12,42 °C` (`14,9 °C`) | `4.299 RPM` | `200` | `2,46%` |
| **`RACK-02`** | `40.320` | **`73,06%`** | **`68,17%`** | **`23,14 °C` (`29,5 °C`)** | **`36,13 °C`** | `13,00 °C` (`14,8 °C`) | **`4.858 RPM`** | **`7.540`** | **`92,63%`** |
| **`RACK-03`** | `40.320` | `55,44%` | `57,55%` | `20,96 °C` (`27,6 °C`) | `33,68 °C` | `12,72 °C` (`19,9 °C`) | `4.182 RPM` | `200` | `2,46%` |
| **`RACK-04`** | `40.320` | `55,14%` | `57,54%` | `21,03 °C` (`27,6 °C`) | `33,46 °C` | `12,42 °C` (`14,9 °C`) | `4.298 RPM` | `200` | `2,46%` |

**Interpretasi & Rekomendasi Operasional:**
- `RACK-02` merupakan **rak paling bermasalah** secara absolut: menyumbang **`92,63%` (`7.540 / 8.140`)** dari total insiden hotspot 7 hari, beroperasi pada rata-rata CPU `~17,9` poin persentase lebih tinggi daripada rak lainnya (`73,06%` vs `~55,1%–55,4%`), dengan puncak suhu inlet mencapai `29,5 °C` (`+2,5 °C` di atas ambang aman ASHRAE Kelas A1 `27,0 °C`).
- Sebaliknya, `RACK-01`, `RACK-03`, dan `RACK-04` masing-masing hanya mencatat `200` server-menit hotspot (`2,46%`, berasal dari ekskursi termal ringan sesekali hingga `27,6 °C`).
- **Tindakan yang disarankan:** Mendistribusikan sebagian beban *High-Performance Computing* (HPC) dari `RACK-02` ke `RACK-01`/`RACK-04` atau memasang *cold-aisle containment* dan menurunkan *supply temperature* CRAC selama jam sibuk `08:00–17:00 UTC`.

### Temuan 2 — Anomali Degradasi Kipas Terselubung pada `RACK-03` yang Hanya Terdeteksi oleh Aturan Delta-T Relatif

Pada periode 7 hari, `RACK-03` mengalami **`1.680` sampel server-menit** gangguan kipas periodik (setara 84 episode blok 5 menit). Selama episode tersebut:
- Rata-rata putaran kipas anjlok sekitar **65%** dari normal (`~4.299 RPM`) menjadi **`1.497 RPM`**.
- Akibat terhambatnya aliran udara internal, **rata-rata `Delta-T` melonjak ke `19,65 °C`** (dengan nilai maksimum `19,9 °C`), sementara suhu inlet tetap sejuk di **`18,8–19,6 °C`** (jauh di bawah ambang `27,0 °C`) dan `max_delta_t_c` masih berada tepat di bawah batas absolut `20,0 °C`.

**Interpretasi & Nilai Tambah Sistem:**
- Jika deteksi hanya mengandalkan suhu inlet (`> 27,0 °C`) atau batas keras absolut (`> 20,0 °C`), **100% insiden kegagalan kipas ini akan lolos sebagai *false negative*** (*blind spot* operasional).
- Mekanisme pembanding **Delta-T relatif antar-rak (`> 5,0 °C` di atas rata-rata rak rekan)** pada Spark Streaming berhasil mengisolasi anomali `RACK-03` secara *real-time* (selisih rata-rata `+5,7 °C` hingga `+6,9 °C` dibandingkan rak rekan yang berada di `12,4–13,9 °C`), memberikan peringatan dini sebelum terjadi kerusakan perangkat keras akibat panas buang (*exhaust heat*).

### Temuan 3 — Efisiensi Energi (PUE Harian Stabil di Kelas Modern) & Dampak Siklus Beban Jam Sibuk vs Non-Sibuk

Data agregat harian dari view `facility_pue_daily` dan perbandingan pola diurnal 7 hari disajikan pada dua tabel berikut:

#### Tabel Harian 7 Hari (`facility_pue_daily`)

| Tanggal (UTC) | Energi IT (`kWh`) | Energi Pendingin CRAC (`kWh`) | Total Energi Fasilitas (`kWh`) | PUE Implementasi (`1,10×`) | PUE Harfiah (`IT+CRAC / IT`) |
|---|---:|---:|---:|---:|---:|
| `2026-11-27` | `415,51` | `97,22` | `564,00` | `1,3574` | `1,2340` |
| `2026-11-28` | `415,65` | `97,20` | `564,13` | `1,3572` | `1,2338` |
| `2026-11-29` | `415,50` | `97,33` | `564,11` | `1,3577` | `1,2342` |
| `2026-11-30` | `415,52` | `97,21` | `564,00` | `1,3573` | `1,2339` |
| `2026-12-01` | `415,53` | `97,21` | `564,01` | `1,3573` | `1,2339` |
| `2026-12-02` | `415,63` | `97,24` | `564,16` | `1,3574` | `1,2340` |
| `2026-12-03` | `415,55` | `97,19` | `564,01` | `1,3573` | `1,2339` |
| **Total / Rata-rata 7 Hari** | **`2.908,89`** | **`680,58`** | **`3.948,41`** | **`1,3574`** | **`1,2340`** |

*(Rentang PUE per jam selama 168 jam: minimum `1,3460` dan maksimum `1,3660` pada skala `1,10×`, atau `1,2236–1,2418` pada skala harfiah — seluruhnya berada pada kisaran ideal fasilitas data center modern `1,2–1,5`.)*

#### Perbandingan Jam Sibuk (`08:00–17:00 UTC`) vs Jam Non-Sibuk (`17:00–08:00 UTC`)

| Metrik (Rata-rata per Jam) | Jam Sibuk (`08:00–17:00 UTC`, `n = 63` jam) | Non-Sibuk (`17:00–08:00 UTC`, `n = 105` jam) | Selisih / Perubahan Relatif |
|---|---:|---:|---:|
| Rata-rata CPU Armada | `75,06%` | `50,48%` | `+24,58 pp` (`+48,69%`) |
| Daya IT (`kWh/jam`) | `18,45` | `16,63` | `+1,82 kWh/jam` (`+10,94%`) |
| Daya Pendingin CRAC (`kWh/jam`) | `4,42` | `3,83` | `+0,59 kWh/jam` (`+15,40%`) |
| Rata-rata Suhu Inlet Server | `22,77 °C` | `20,80 °C` | `+1,97 °C` |
| Rata-rata Suhu Outlet Server | `36,33 °C` | `32,89 °C` | `+3,44 °C` |
| Rata-rata PUE (`1,10×`) | `1,3636` | `1,3530` | `+0,0106` |

**Interpretasi:** Pada jam sibuk, kenaikan beban komputasi sebesar `+24,58` poin persentase menaikkan konsumsi daya pendingin CRAC secara lebih curam (`+15,40%`) dibandingkan kenaikan daya IT (`+10,94%`), sehingga PUE sedikit naik dari `1,3530` ke `1,3636`. Hal ini menunjukkan bahwa pada kondisi beban puncak dan frekuensi *HPC surge* yang meningkat (1/3 blok pada jam kerja vs 1/10 blok di luar jam kerja), sistem pendingin bekerja lebih keras per unit daya IT.

### Temuan 4 — Korelasi Sangat Kuat Antara Beban Komputasi, Suhu Outlet, dan Konsumsi Daya Fasilitas

Pada tingkat agregasi per jam (`n = 168` jam), korelasi Pearson antara rata-rata beban CPU dengan **Daya IT (`r = 0,9998`)**, **Total Daya Fasilitas (`r = 0,9998`)**, dan **Suhu Outlet (`r = 0,9995`)** mendekati linier sempurna. Di tingkat per menit per server (`n = 161.280`), korelasi `CPU` vs `Outlet` tetap sangat kuat (**`r = 0,9653`**). Keterkaitan ini memvalidasi bahwa metrik telemetri komputasi dapat dijadikan indikator awal (*leading indicator*) untuk *capacity planning* daya listrik dan antisipasi beban termal di ruang server.

---

## Bab 8 — Pengujian Otomatis, Optimasi Sumber Daya & Reprodusibilitas (Komponen Bonus)

Sebagai penguatan mutu perangkat lunak dan pemenuhan kategori **bonus (+5)** pengujian otomatis pipeline, repositori menyediakan **96 kasus uji otomatis `pytest`** (terdiri dari 90 tes unit dan 6 tes integrasi *end-to-end*) yang seluruhnya terverifikasi lulus (`96 passed in 85.34s` pada verifikasi PowerShell dan `96 passed in 90.24s` pada Dev Container pasca-penggabungan PR anggota).

### 8.1 Cakupan Suite Pengujian (`src/tests/`)

| Berkas Uji | Fungsi (`def test_*`) | Kasus Uji (`pytest`) | Cakupan Pengujian |
|---|---:|---:|---|
| `test_dashboards.py` | `2` | `2` | Validasi statis struktur JSON, UID, jumlah panel (`12` real-time, `11` historis), panel wajib topik, dan datasource `dw-postgres` pada dashboard Grafana |
| `test_etl_quarantine.py` | `7` | `18` | Validasi rule karantina `inconsistent_unit` (12 *seed* terparametrisasi), `counter_reset` di awal/tengah jam, *genuine reboot*, `missing`, serta *zero-division guard* PUE pada `load_hour()` |
| `test_generator.py` | `10` | `10` | Armada 22 perangkat, rentang fisik normal, pola surge `RACK-02`, serta uji korelasi positif CPU–suhu–daya 168 jam |
| `test_injector.py` | `12` | `12` | Validasi 5 jenis injeksi kotor (`out_of_range`, `missing`, `duplicate`, `inconsistent_unit`, `counter_reset`), ketepatan `dirty_rate`, dan persistensi resume log ground truth |
| `test_pipeline.py` | `6` | `6` | Tes integrasi E2E penuh (`MQTT -> Kafka -> MongoDB/Spark -> Airflow ETL -> PostgreSQL`), evaluasi recall 6 kategori kotor & dropout, pembersihan data uji |
| `test_router.py` | `4` | `10` | Pemetaan topik MQTT ke Kafka (`server`, `pdu`, `crac`), ekstraksi `device_id`, dan penolakan kasus topik tak dikenal |
| `test_simulator_dropout.py` | `4` | `8` | Jadwal outage deterministik `is_in_outage` (5 batas waktu terparametrisasi), pencatatan idempoten `record_dropout`, dan verifikasi pemulihan |
| `test_streaming_batch.py` | `3` | `4` | Kontrak import paket `streaming.*`, transaksi atomik & retry publish `RESOLVED` ke Kafka, serta `ValueError` pada `rolling_pue(0.0)` dan `(-5.0)` |
| `test_streaming_rules.py` | `12` | `15` | Aturan `INLET`, `DELTA_T` absolut & relatif antar-rak (termasuk kalibrasi jam puncak diurnal), `INLET_AND_DELTA_T`, dan transisi `ALERT` -> `RESOLVE` |
| `test_time_window.py` | `9` | `11` | Penjajaran window UTC `resolve_window`, toleransi jam berjalan, `synthetic_offset`, serta konfigurasi `HPC_SURGE_EVERY` & `FAN_FAULT_EVERY` |
| **Total Suite Pengujian** | **`69`** | **`96` (`90` unit + `6` E2E)** | Seluruh kasus uji lulus tanpa kegagalan maupun pelemahan asersi |

### 8.2 Optimasi Memori Docker & Reprodusibilitas Lintas Mesin

Untuk memastikan seluruh stack dapat berjalan lancar pada perangkat dosen/penguji dengan RAM 8–16 GB tanpa koneksi internet saat startup runtime:

1. **Pre-Fetch JAR Spark Offline & Agnostik Arsitektur (`Dockerfile.spark`):**
   - `openjdk-17-jre-headless` dan `procps` diinstal dengan symlink dinamis `/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)` sehingga berjalan baik di CPU `amd64` (Windows/Linux) maupun `arm64` (Apple Silicon).
   - Seluruh 11 berkas JAR konektor `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5` diunduh saat `docker build` ke `/opt/spark-jars/` dan dimuat via `--jars`, menghilangkan unduhan Maven saat runtime (menghemat ~26 detik startup dan menghilangkan ketergantungan akses `repo1.maven.org`).
2. **YAML Build Anchor & Healthchecks (`docker-compose.yml`):**
   - Anchor `x-airflow-build` memastikan seluruh layanan Airflow dapat di-build konsisten; ditambah *healthcheck* pada `airflow-scheduler` dan `airflow-webserver`, serta isolasi volume `simulator_output:/output` agar `docker compose down -v` mereset state bersih tanpa mengotori repo host.
3. **Hasil Penalaan Memori (`docker stats --no-stream`):**

| Layanan Runtime | Sebelum Optimasi Memori | Sesudah Optimasi Memori | Batas (`mem_limit`) |
|---|---:|---:|---:|
| `hotspot` (PySpark + Watchdog) | `1.053,0 MiB` | `888,8 MiB` | `1024m` |
| `airflow-webserver` | `708,8 MiB` | `775,8 MiB` | `896m` |
| `airflow-scheduler` | `606,0 MiB` | `525,5 MiB` | `896m` |
| `mysql` | `453,9 MiB` | `451,5 MiB` | `640m` |
| `kafka` | `472,7 MiB` | `434,4 MiB` | `768m` |
| `mongodb` | `276,9 MiB` | `216,1 MiB` | `512m` |
| `postgres` | `121,0 MiB` | `128,0 MiB` | `384m` |
| `grafana` | `99,5 MiB` | `77,2 MiB` | `256m` |
| `archive` | `26,2 MiB` | `27,4 MiB` | `192m` |
| `bridge` | `24,6 MiB` | `20,8 MiB` | `192m` |
| `simulator` | `70,9 MiB` | `19,9 MiB` | `192m` |
| `mosquitto` | `4,2 MiB` | `4,4 MiB` | `64m` |
| **Total Steady-State (12 Service)** | **`3.917,7 MiB` (`3,83 GiB`)*** | **`3.569,7 MiB` (`3,49 GiB`)** | **`0` OOM (`Exit 137`)** |

*\*Catatan: `3.917,7 MiB` (`3,83 GiB`) merupakan jumlah eksak pada snapshot tabel sebelum optimasi (puncak gabungan steady-state mencapai `~3,94 GiB`). Pada kolom sesudah optimasi, penjumlahan nilai terukur asli adalah `3.569,7 MiB` (`3,49 GiB`; selisih `0,1 MiB` pada penjumlahan kolom berasal dari pembulatan 1 desimal per baris).*

![Bukti Pengujian Pytest, Backfill Airflow & Docker Stats](src/docs/images/docker-stats-pytest.jpg)
*Gambar 8.1 — Verifikasi eksekusi backfill DAG `warehouse_etl`, suite pengujian `pytest` (`94 passed in 71.38s` pada snapshot sebelum penambahan `test_dashboards.py`), dan penggunaan memori 12 service runtime (`docker stats --no-stream`).*

---

## Bab 9 — Keterbatasan Sistem & Rencana Pengembangan

Secara objektif, sistem saat ini memiliki beberapa batasan cakupan desain yang dapat menjadi pengembangan lanjutan:

1. **Panel Karantina Kosong Saat *Cold Start*:** Proses `backfill` 7 hari sengaja hanya membangkitkan data bersih agar analitik dasar historis stabil, sedangkan DAG `warehouse_etl` berjalan setiap pergantian jam (`@hourly`). Oleh karena itu, tabel `quarantine_invalid_metrics` pada stack baru akan kosong sampai pergantian jam UTC berikutnya atau sampai DAG dipicu manual untuk jam berjalan.
2. **Perbedaan Granularitas `is_hotspot` Warehouse vs Streaming:** Kolom `is_hotspot` pada `fact_server_metrics` dihitung pada grain 1 menit per server tanpa perbandingan antar-rak, sedangkan alert real-time `alert_hotspot` dievaluasi pada window 5 menit per rak dengan aturan Delta-T relatif. Ke depan, dapat ditambahkan tabel fakta agregat 5 menit per rak di warehouse untuk menyamakan definisi historis dan real-time.
3. **Penanganan `inconsistent_unit` Bersifat Karantina, Bukan Konversi:** ETL saat ini bergantung pada deklarasi eksplisit key `"units"` dan mengarantina payload dengan satuan non-kanonis (tidak mengonversi nilai °F ke °C atau W ke kW secara otomatis sebelum dimuat ke fakta). Di jalur streaming, pesan bersatuan non-kanonis tersaring oleh rentang numerik `SCHEMA` tanpa membaca kolom `"units"`.
4. **Batas Evaluasi `counter_reset` per Jam UTC:** Fungsi `counter_resets()` di `etl/pipeline.py` mengevaluasi penurunan nilai `uptime_s` di dalam satu jendela jam `[start, end)` secara terisolasi. Kondisi reboot yang menghasilkan `uptime_s > 0` tepat pada sampel pertama jam baru (namun lebih kecil dari sampel terakhir jam sebelumnya) belum dibandingkan lintas batas jam.
5. **Status CRAC Konstan `"RUNNING"`:** Simulator saat ini belum menyimulasikan mode transisi `"STANDBY"` maupun kegagalan unit CRAC, meskipun validasi ETL telah mendukung kedua nilai status tersebut.
6. **Kanal Notifikasi Alert Berbasis Kafka:** Alert `alerts.hotspot` dan `alerts.heartbeat` diterbitkan sebagai *event stream* di Apache Kafka dan tersimpan di PostgreSQL untuk Grafana; penambahan layanan konsumen eksternal (*webhook* Slack/Discord/Telegram/Email) dapat langsung berlangganan topik Kafka tersebut tanpa mengubah logika Spark.

---

## Bab 10 — Pernyataan Penggunaan AI Generatif

Sesuai ketentuan keterbukaan akademik mata kuliah Pemrosesan dan Infrastruktur Data (PID), kelompok **`PID-D-04`** menyatakan secara transparan bahwa kami memanfaatkan alat bantu AI generatif dalam pengembangan proyek ini dengan rincian sebagai berikut:

- **Alat yang Digunakan:** **Google Antigravity** (asisten pemrograman dan rekayasa perangkat lunak berbasis *Large Language Model*).

| Tahapan / Area | Bentuk Bantuan AI | Peran, Modifikasi & Verifikasi oleh Tim |
|---|---|---|
| **Perancangan Arsitektur & Dokumentasi Desain** | Membantu merumuskan keputusan desain arsitektur, rancangan *Star Schema*, dan diagram alur pipeline | Tim meninjau kesesuaian spesifikasi `TOPIK-5.md`, memilih aturan bisnis (seperti faktor overhead PUE `1,10×` dan batas relatif Delta-T `5,0 °C`), dan menyetujui keputusan akhir |
| **Implementasi Kode & Infrastruktur Docker** | Membantu menyusun kerangka awal layanan Python (`simulator`, `bridge`, `archive`, `etl`, `streaming`), query SQL/DDL, JSON dashboard Grafana, serta konfigurasi `Dockerfile` / `docker-compose.yml` | Tim mengonfigurasi parameter lingkungan (`.env`), mengkalibrasi profil beban diurnal & gangguan kipas, menyusun query analitik warehouse, dan memvalidasi panel Grafana real-time maupun historis |
| **Pengujian Otomatis & Audit Kualitas** | Membantu menyusun test case `pytest` (unit dan E2E) serta melakukan audit *code review* dan pengecekan *edge case* (`atomic Kafka publish`, `zero-division guard`, penalaan memori) | Tim menjalankan seluruh stack Docker Compose secara langsung, mengeksekusi penuh `pytest src/tests -v` (`96 passed`), memverifikasi log `integration_test_report.json` (`213/213`), dan menguji live skenario `INLET`, `DELTA_T`, transisi `RESOLVED`, serta `SILENT -> RECOVERED` |
| **Penyusunan Laporan & Panduan** | Membantu merapikan struktur penulisan `README.md` dan menyusun draf `laporan.md` | Seluruh angka metrik, tabel hasil uji, korelasi, penggunaan memori, dan keterbatasan sistem diaudit langsung terhadap kode sumber serta output eksekusi aktual oleh tim. Setiap anggota tim menguasai dan siap menjelaskan serta memodifikasi komponen tanggung jawabnya pada sesi presentasi dan tanya jawab. |
