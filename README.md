# Telemetry Data Center & Pipeline Analitik End-to-End — Kelompok PID-D-04

Proyek Akhir mata kuliah **Pemrosesan dan Infrastruktur Data (CCE61315)** Kelas D — **Topik 5 Varian A (Data Center: Rak Server)**. Sistem menyimulasikan 22 perangkat IoT ruang server secara real-time maupun historis 7 hari, menggabungkan jalur pemrosesan *streaming* (Spark Structured Streaming) dan *batch warehouse* (Airflow + Pandas + PostgreSQL Star Schema) serta pemantauan otomatis via Grafana.

## Identitas Kelompok

- **Kelompok:** `PID-D-04` (Kelas D)
- **Topik:** Topik 5 — Data Center / Network Telemetry (Varian A: Rak Server)
- **Anggota:**
  1. **Hayqal Husein Alhabsyi** — `245150301111027`
  2. **Shakila Jaane Danish** — `245150300111028`
  3. **Lionel Dmitri Siahaan** — `245150307111046`

## Arsitektur Sistem

```mermaid
flowchart LR
    SIM["Simulator Python<br/>(22 Perangkat: 16 Server, 4 PDU, 2 CRAC)<br/>+ Injeksi Data Kotor & Dropout"] -->|MQTT QoS 1| MQTT["Eclipse Mosquitto<br/>(:1883)"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge<br/>(router.py)"]
    BRIDGE -->|telemetry.servers / pdus / cracs| KAFKA["Apache Kafka KRaft<br/>(:9092 internal / :9094 host)"]
    KAFKA --> SPARK["Spark Structured Streaming<br/>(hotspot + rack_minute_v2 + pue + last_seen + watchdog)"]
    KAFKA --> ARCHIVE["Kafka Archive Consumer<br/>(archive/main.py)"]
    ARCHIVE --> MONGO[("MongoDB<br/>raw_documents.raw_telemetry")]
    BACKFILL["Backfill 7 Hari<br/>(168 jam UTC bersih)"] --> MONGO
    BACKFILL --> PG[("PostgreSQL Data Warehouse<br/>Star Schema + Tabel Streaming")]
    MYSQL[("MySQL Master Metadata<br/>master_racks / devices / thresholds")] --> AIRFLOW["Apache Airflow<br/>(DAG warehouse_etl @hourly + etl-bootstrap)"]
    MONGO --> AIRFLOW
    AIRFLOW --> PG
    SPARK -->|alerts.hotspot / alerts.heartbeat / telemetry.pue| KAFKA
    SPARK --> PG
    PG --> GRAFANA["Grafana OSS<br/>(:3000 Auto-Provisioned)"]
```

## Daftar Service & Port

| Service | Peran | Port Host Default | Batas Memori (`mem_limit`) |
| --- | --- | --- | --- |
| `mosquitto` | Broker MQTT Eclipse Mosquitto | `127.0.0.1:1883` | `64m` |
| `kafka` | Broker Apache Kafka (KRaft mode) | `127.0.0.1:9094` | `768m` (`KAFKA_HEAP_OPTS=-Xmx512m -Xms256m`) |
| `mongodb` | Penyimpanan dokumen mentah (`raw_telemetry`) | `127.0.0.1:27017` | `512m` (`wiredTigerCacheSizeGB=0.25`) |
| `mysql` | Metadata master perangkat & ambang batas | `127.0.0.1:3306` | `640m` |
| `postgres` | Data warehouse star schema, tabel streaming & DB Airflow | `127.0.0.1:5432` | `384m` |
| `airflow-webserver` | Web UI Apache Airflow (`2` worker Gunicorn) | `127.0.0.1:8080` | `896m` |
| `airflow-scheduler` | Penjadwal DAG `warehouse_etl` (`@hourly`) | — | `896m` |
| `hotspot` | PySpark Structured Streaming + watchdog heartbeat | — | `1024m` (`SPARK_DRIVER_MEMORY=512m`) |
| `bridge` | Penghubung topik MQTT `datacenter/#` ke topik Kafka | — | `192m` |
| `archive` | Konsumen Kafka lossless ke MongoDB | — | `192m` |
| `simulator` | Generator 22 perangkat (~1 msg/s/perangkat) + injeksi kotor | — | `192m` |
| `grafana` | Dashboard real-time & historis 7 hari | `127.0.0.1:3000` | `256m` |
| *Init / One-shot jobs* | `kafka-init`, `schema-init`, `master-init`, `airflow-db-init`, `airflow-init`, `backfill`, `etl-bootstrap` | — | `backfill: 512m`, `airflow-init/etl-bootstrap: 768m` |

## Prasyarat

- **Docker Engine / Docker Desktop** dengan **Docker Compose v2** (`docker compose version`).
- **RAM:** Disarankan **16 GB** (minimum **8 GB** dengan alokasi Docker/WSL2 minimal 6 GB; total *steady-state* terukur sekitar `~3–4 GiB`).
- **Python 3.11+** (opsional di host, hanya bila ingin menjalankan `pytest src/tests -v` dari host).

## Langkah Menjalankan dari Nol

1. **Masuk ke direktori proyek, lalu bangun image dan nyalakan seluruh stack langsung dari nol** *(tidak wajib membuat `.env` terlebih dahulu; seluruh layanan sudah memakai nilai default lokal)*:
   ```bash
   docker compose up -d --build --wait
   ```
   Perintah ini otomatis menjalankan `kafka-init`, `schema-init`, `master-init`, `airflow-db-init`, `airflow-init`, `backfill` (168 jam historis), dan `etl-bootstrap` sebelum mengaktifkan scheduler dan seluruh pipeline.

   *(Opsional — hanya bila ingin mengubah port, parameter demo, atau kredensial di luar lokal: salin template `cp src/docker/.env.example .env` atau `Copy-Item src/docker/.env.example .env` di PowerShell, ubah nilai `change_me_*`, lalu jalankan perintah di atas.)*

2. **Pastikan proses bootstrap historis selesai sukses:**
   ```bash
   docker compose ps -a
   docker compose logs -f backfill etl-bootstrap
   ```
   Tunggu hingga `backfill` dan `etl-bootstrap` berstatus `Exited (0)` serta seluruh service runtime (termasuk `airflow-webserver`, `airflow-scheduler`, dan `grafana`) berstatus `healthy` / `Up`.

3. **Buka dashboard & orkestrator:**
   - **Grafana:** `http://127.0.0.1:3000` (akses anonim *Viewer* aktif; dashboard default `Data Center - Real-Time Telemetry` dan `Data Center - Historical Analytics (7 Hari)` ter-provision otomatis. Login admin memakai `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` dari `.env`).
   - **Apache Airflow:** `http://127.0.0.1:8080` (login memakai `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` dari `.env`, default `admin` / `change_me_airflow`; DAG aktif `warehouse_etl`).

## Pratinjau Sistem (Grafana & Airflow)

### 1. Grafana — Real-Time Telemetry (`dc-realtime`)
![Grafana Real-Time Overview](src/docs/images/grafana-realtime-overview.jpg)
![Grafana Real-Time Heatmap & Fan RPM](src/docs/images/grafana-realtime-metrics.jpg)
![Grafana Real-Time Alert Hotspot](src/docs/images/grafana-realtime-alerts.jpg)
![Grafana Real-Time PUE & Heartbeat Watchdog](src/docs/images/grafana-realtime-pue-heartbeat.jpg)

### 2. Grafana — Historical Analytics 7 Hari (`dc-historical`)
![Grafana Historical PUE & Beban Daya](src/docs/images/grafana-historical-pue.jpg)
![Grafana Historical Heatmap & Korelasi CPU](src/docs/images/grafana-historical-correlation.jpg)
![Grafana Historical Rack Bermasalah & Karantina ETL](src/docs/images/grafana-historical-quarantine.jpg)

### 3. Apache Airflow — Orkestrator Batch ETL (`warehouse_etl`)
![Apache Airflow DAG warehouse_etl](src/docs/images/airflow-warehouse-dag.png)

### 4. Status 19 Layanan Docker Compose (`docker compose ps -a`)
![Status 19 Layanan Docker Compose](src/docs/images/docker-compose-ps.jpg)

## Panduan Demo Singkat

Secara default simulator memakai parameter operasional realistis (`HPC_SURGE_EVERY=10` tiap 50 menit, `FAN_FAULT_EVERY=24` tiap 2 jam, `SIM_DROPOUT_INTERVAL_S=1800` tiap 30 menit). Untuk mendemokan seluruh fitur dalam 3–5 menit:

1. **Siapkan `.env` bila belum ada (`cp src/docker/.env.example .env`), lalu aktifkan skenario cepat di `.env`:**
   ```env
   HPC_SURGE_EVERY=1
   FAN_FAULT_EVERY=1
   FAN_FAULT_RACK=RACK-03
   SIM_DROPOUT_INTERVAL_S=300
   SIM_DROPOUT_DURATION_S=150
   SIM_DROPOUT_DEVICE=srv-r03-04
   ```
2. **Terapkan konfigurasi ke container `simulator`** (`restart` saja tidak memuat ulang environment):
   ```bash
   docker compose up -d simulator
   docker compose logs -f simulator hotspot
   ```
   - `HPC_SURGE_EVERY=1` memicu lonjakan suhu inlet `RACK-02` (> 27 °C) pada `alert_hotspot` (`alert_reason='INLET'`) dalam ~1 menit.
   - `FAN_FAULT_EVERY=1` menurunkan `fan_rpm` `RACK-03` dan menaikkan selisih *outlet − inlet* (> 5 °C di atas rata-rata rak lain), memicu `alert_hotspot` dengan `alert_reason='DELTA_T'`.
   - `SIM_DROPOUT_INTERVAL_S=300` & `SIM_DROPOUT_DURATION_S=150` membuat watchdog menandai `srv-r03-04` sebagai `SILENT` setelah > 2 menit senyap dan pulih ke `RECOVERED` di tabel `alert_device_heartbeat` serta topik Kafka `alerts.heartbeat`.

   > **Catatan kolom `Resolved`:** Dengan `HPC_SURGE_EVERY=1` dan `FAN_FAULT_EVERY=1`, alert aktif terus sehingga kolom `Resolved` di Grafana menampilkan `-`. Untuk memperlihatkan transisi `ACTIVE` -> `RESOLVED` (kolom `Resolved` terisi timestamp), ubah keduanya menjadi `2` (aktif 5 menit, pulih 5 menit) lalu jalankan ulang `docker compose up -d simulator`.

3. **Isi tabel karantina data kotor sebelum/saat demo (opsional):**
   Backfill 7 hari hanya memuat data bersih, sehingga `quarantine_invalid_metrics` kosong pada awal startup sampai jam UTC berjalan berganti untuk DAG `@hourly`. Untuk memverifikasi karantina segera tanpa menunggu pergantian jam, jalankan DAG `warehouse_etl` pada jam berjalan atau jalankan suite integrasi `pytest` (lihat bagian pengujian di bawah).

## Menjalankan Pengujian (`pytest`)

Suite berisi tes unit dan tes integrasi end-to-end (`MQTT -> Kafka -> MongoDB/Spark -> Airflow -> PostgreSQL`):

```bash
pytest src/tests -v
```
*(Atau `pytest -c src/pytest.ini -v`. Saat `.env` tidak ada, `test_pipeline.py` otomatis memakai nilai default lokal yang sama dengan `docker-compose.yml`; apabila `.env` tersedia di root proyek, nilai di dalamnya akan dipakai sebagai override.)*

- **Ground truth simulator (`simulator_output:/output`):** Simulator menulis log audit injeksi `dirty_injection_ground_truth.json` ke named volume `simulator_output` sehingga terisolasi per stack dan otomatis bersih saat `docker compose down -v`. Untuk memeriksa isinya:
  ```bash
  docker compose exec simulator head -n 30 /output/dirty_injection_ground_truth.json
  ```
- **Laporan uji integrasi:** `src/tests/test_pipeline.py` mengevaluasi 6 kategori data kotor pada jam uji terisolasi (`2026-01-15T10:00Z`) lalu menulis ringkasan recall ke `output/integration_test_report.json` di host dan membersihkan data uji agar dashboard tidak tercemar.

## Detail Teknis Pipeline

### 1. Ingestion & Streaming (`archive`, `bridge`, `hotspot`)
- Service `archive` menyimpan seluruh byte payload dari `telemetry.servers`, `telemetry.pdus`, dan `telemetry.cracs` ke MongoDB `raw_documents.raw_telemetry` (nama DB mengikuti `MONGO_DB`), beserta `arrival_timestamp`, `event_timestamp`, topik, partisi, offset, dan key Kafka. Offset di-commit setelah *bulk write* sukses; indeks unik `(topic, partition, offset)` mencegah duplikasi saat replay.
- Listener eksternal Kafka (`127.0.0.1:${KAFKA_EXTERNAL_PORT:-9094}`) terikat ke `127.0.0.1`. Mengubah `BIND_ADDRESS` saja tidak cukup untuk akses jarak jauh karena klien diarahkan oleh `KAFKA_ADVERTISED_LISTENERS`; sesuaikan listener `EXTERNAL` bila perlu diakses dari host lain (komunikasi antar-container tetap memakai `kafka:9092`).
- Service `hotspot` menjalankan Spark Structured Streaming dengan JAR konektor Kafka yang sudah di-bundle di image (`/opt/spark-jars`) dan checkpoint persisten di volume `spark_checkpoints`:
  - **Deteksi Hotspot (`hotspot_v2` → `alert_hotspot` & `alerts.hotspot`):** Window 5 menit geser 1 menit dengan watermark 5 menit (mode `update`). Alert aktif jika `avg(inlet_temp_c) > 27.0` (`INLET`), `max(outlet - inlet) > 20.0`, atau `avg_delta_t_c` rak melebihi rata-rata rak lain pada window yang sama sebesar `> 5.0 °C` (`DELTA_T` / `INLET_AND_DELTA_T`). Pengiriman Postgres + Kafka bersifat atomik *at-least-once* (publish sebelum commit).
  - **Metrik Rak per Menit (`rack_minute_v2` → `streaming_rack_metrics`):** Rata-rata inlet, outlet, Delta-T, CPU, memori, dan fan RPM per rak dalam window tumbling 1 menit.
  - **PUE Berjalan (`pue` → `streaming_pue` & `telemetry.pue`):** PUE window 5 menit geser 1 menit.
  - **Liveness Watchdog (`last_seen` → `device_last_seen` & `alert_device_heartbeat` + `alerts.heartbeat`):** Mengecek setiap 15 detik perangkat yang belum mengirim telemetri `> 2 menit` (`SILENT` → `RECOVERED`).

### 2. Warehouse Historis & Airflow ETL (`backfill`, `etl-bootstrap`, `warehouse_etl`)
- `schema-init` menjalankan `src/warehouse/schema.sql` dan `src/streaming/schema.sql` secara idempoten.
- `backfill` memuat **168 jam UTC terakhir sebelum jam berjalan** (atau mulai dari `BACKFILL_START_ISO` yang berzona waktu dan sejajar jam), satu pesan per menit untuk 22 perangkat ke MongoDB dengan `_id` deterministik dan koordinat sintetis `partition=-1`, lalu mencatat jendela di `bootstrap_window`.
- `master-init` membuat dan mengisi `master_racks`, `master_devices`, dan `master_thresholds` di MySQL tanpa menimpa ambang batas yang disesuaikan operator.
- `etl-bootstrap` memproses jendela 7 hari dari `bootstrap_window`, kemudian DAG `warehouse_etl` (`@hourly`, UTC) memproses tiap jam selesai secara atomik & idempoten: mengkarantina record invalid (`malformed`, `out_of_range`, `missing`, `duplicate`, `inconsistent_unit`, `counter_reset`) ke `quarantine_invalid_metrics`, memperbarui dimensi, dan mengisi `fact_server_metrics` (grain `(device_key, minute_timestamp)`) serta `fact_facility_power_hourly` (1 baris per jam).
- **Rumus PUE:** `1.10 × (ΣPDU + ΣCRAC) / ΣPDU` (overhead fasilitas non-CRAC 10%). Pada profil sensor standar (PDU `3,5–5,0 kW`, CRAC `1,5–2,5 kW`), PUE berada di kisaran `~1,27–1,49`. View `facility_pue_daily` menghitung PUE harian dari total energi fasilitas dibagi total energi IT harian. Nilai PUE historis > 2,2 pada volume lama dipertahankan sebagai sinyal inefisiensi sepanjang cocok dengan sensor mentah.

## Troubleshooting

- **Bentrok port host (`3000`, `8080`, `5432`, `3306`, `27017`, `1883`, `9094`):** Ubah variabel port terkait pada `.env` (mis. `POSTGRES_PORT=5433`, `GRAFANA_PORT=3001`) lalu jalankan ulang `docker compose up -d`.
- **Laptop RAM 8 GB terasa penuh:** Pantau penggunaan dengan `docker stats --no-stream`. Seluruh service sudah memakai `mem_limit`, heap Kafka (`512m`), driver Spark (`512m`), worker Airflow (`2`), dan cache WiredTiger MongoDB (`0.25 GB`). Tutup aplikasi berat lain saat demo dan pastikan alokasi memori Docker Desktop / WSL2 minimal 6 GB.
- **Error `docker-credential-* executable file not found in $PATH` saat build:** Disebabkan konfigurasi `credsStore` Docker lokal yang tidak valid (sering terjadi di Dev Container). Jalankan dengan config kosong sementara:
  ```bash
  mkdir -p /tmp/empty-docker-config && DOCKER_CONFIG=/tmp/empty-docker-config docker compose up -d --build --wait
  ```
- **Reset bersih seluruh volume & data:**
  ```bash
  docker compose down -v
  ```

## Struktur Folder

```text
.
├── .gitignore
├── README.md                   # Panduan menjalankan sistem dari nol & skenario demo
├── docker-compose.yml          # Orkestrasi lengkap 19 layanan (init + runtime)
├── laporan.md                  # Laporan akhir: arsitektur, star schema, data quality & temuan
├── slides.pdf                  # Slide presentasi kelompok PID-D-04
├── video-demo.link             # Tautan video demo kelompok (YouTube Unlisted, <= 5 menit)
├── refleksi/                   # Berkas refleksi individu tiap anggota (NIM_Nama.md)
└── src/
    ├── constants.py            # Sumber tunggal topik Kafka, faktor PUE, ambang hotspot
    ├── pytest.ini              # Konfigurasi suite pengujian otomatis
    ├── airflow/dags/           # DAG warehouse_etl (@hourly)
    ├── archive/                # Kafka -> MongoDB raw archival
    ├── bridge/                 # MQTT -> Kafka router & bridge
    ├── config/
    │   ├── grafana/
    │   │   ├── dashboards/     # realtime.json, historical.json
    │   │   └── provisioning/   # Datasource PostgreSQL & loader dashboard
    │   └── mosquitto/          # mosquitto.conf
    ├── docker/                 # .env.example, Dockerfile*, requirements.txt
    ├── docs/images/            # Dokumentasi screenshot Grafana, Airflow & pengujian
    ├── etl/                    # ETL Pandas, validasi data quality & loader warehouse
    ├── master/                 # DDL & seed metadata MySQL
    ├── simulator/              # Generator 22 perangkat, injector data kotor, backfill 7 hari
    ├── streaming/              # Spark Structured Streaming, rules, watchdog, DDL streaming
    ├── tests/                  # Suite pengujian unit, dashboard & integrasi end-to-end (pytest)
    └── warehouse/              # DDL Star Schema, view facility_pue_daily & queries.sql
```
