# Refleksi Individu — Proyek Akhir PID

- **Nama:** Hayqal Husein Alhabsyi
- **NIM:** 245150301111027
- **Kelompok:** `PID-D-04` (Kelas D)
- **Kode Peserta:** `PID-D-14`
- **Topik:** Topik 5 Varian A — Data Center Telemetry (Rak Server)

---

## 1. Kontribusi pada Proyek

Pada proyek ini saya berperan sebagai pengembang utama infrastruktur, pipeline data *end-to-end*, dan integrasi sistem di lingkungan kerja pusat kelompok. Cakupan kontribusi yang saya bangun dan pelihara meliputi:

1. **Infrastruktur & Orkestrasi Docker (`docker-compose.yml`, `Dockerfile`, `Dockerfile.airflow`, `Dockerfile.spark`):** Merancang dan menyatukan seluruh **19 layanan Docker Compose** (12 layanan *runtime* dan 7 *init/one-shot jobs*) dengan *healthcheck*, `depends_on` bertahap, serta batasan sumber daya memori agar dapat dijalankan dengan satu perintah `docker compose up -d --build --wait`.
2. **Simulator, Ingestion & Raw Storage (`src/simulator/`, `src/bridge/`, `src/archive/`):** Membangun simulator **22 perangkat** (16 server, 4 PDU, 2 CRAC), injektor data kotor 5 kategori plus *heartbeat dropout* dengan log *ground truth* terisolasi, *backfill* deterministik 168 jam UTC (`backfill_7days.py`), MQTT-to-Kafka router (`router.py`), serta *lossless archive consumer* ke MongoDB dengan *manual offset commit*.
3. **Stream Processing & Watchdog (`src/streaming/`):** Mengimplementasikan 4 query Spark Structured Streaming (`hotspot_v2`, `rack_minute_v2`, `pue`, `last_seen`) beserta thread `watchdog.py` untuk deteksi perangkat senyap `> 2 menit` (`SILENT` -> `RECOVERED`) dan pelacakan siklus hidup hotspot `ACTIVE` -> `RESOLVED` secara atomik ke PostgreSQL dan topik Kafka.
4. **Master Data, Batch ETL & Star Schema (`src/master/`, `src/etl/`, `src/airflow/`, `src/warehouse/`):** Menyusun skema referensi MySQL (`master_racks`, `master_devices`, `master_thresholds`), pipeline Pandas ETL (`pipeline.py`) dalam DAG Airflow `warehouse_etl` (`@hourly`) dan `etl-bootstrap` untuk mengkarantina 6 kategori data invalid ke `quarantine_invalid_metrics`, serta skema Star Schema PostgreSQL (`dim_rack`, `dim_device`, `dim_time`, `fact_server_metrics`, `fact_facility_power_hourly`, dan view `facility_pue_daily`).
5. **Visualisasi, Pengujian Otomatis & Dokumentasi (`config/grafana/`, `src/tests/`, `README.md`, `laporan.md`):** Menyiapkan auto-provisioning 2 dashboard Grafana (`dc-realtime` 12 panel dan `dc-historical` 11 panel), membangun fondasi suite pengujian otomatis `pytest` (88 unit tes dan 6 tes integrasi *end-to-end*, menjadi **96 kasus uji** bersama 2 tes validasi dashboard oleh Shakila), serta menyusun dokumentasi operasional `README.md` dan laporan akhir `laporan.md`.

---

## 2. Kendala yang Dihadapi & Solusinya

Selama proses *code review* internal dan audit empiris dari kondisi volume kosong (*clean boot*), muncul empat kendala teknis nyata yang berhasil diidentifikasi dan diselesaikan:

1. **Kontrak *At-Least-Once* Event `RESOLVED`, Struktur Paket Python, & Guard Pembagian Nol PUE:**
   - *Kendala:* Pada `src/streaming/main.py`, pemanggilan `publish(events)` ke Kafka awalnya diletakkan **setelah** transaksi PostgreSQL selesai (*commit*). Jika Kafka gagal saat itu dan Spark me-retry *micro-batch*, kueri `RESOLVE_ALERTS` (`WHERE status = 'ACTIVE'`) tidak lagi mengenai baris yang sudah terlanjur `RESOLVED`, sehingga event `RESOLVED` hilang permanen dari topik `alerts.hotspot`. Selain itu, direktori `src/streaming/` belum memiliki `__init__.py` sehingga impor paket gagal saat diuji dari luar container, dan fungsi `rolling_pue()` maupun `load_hour()` belum memiliki penjagaan eksplisit bila total daya IT `<= 0`.
   - *Solusi:* Saya memindahkan `publish(events)` ke dalam blok transaksi `with psycopg.connect(...)` sebelum *commit* agar kegagalan Kafka men-rollback pembaruan database, menambahkan `src/streaming/__init__.py` dengan impor absolut berbasis paket (`from streaming import ...`), menambahkan guard `<= 0` pada `rolling_pue()` serta `load_hour()`, dan mengunci perbaikannya melalui unit test (`test_streaming_batch.py` dan `test_etl_quarantine.py`).

2. **Korelasi Fisik Semu & Aturan Delta-T Belum Relatif Antar-Rak:**
   - *Kendala:* Audit data awal membuktikan `cpu_pct`, `outlet_temp_c`, dan daya PDU dibangkitkan terpisah sehingga korelasinya hampir nol (`corr(cpu, it_kwh) = 0,1006` di level jam dan `corr(cpu, outlet) = 0,1385` di level menit), dan aturan Delta-T baru mengecek ambang absolut `> 20,0 °C` tanpa membandingkan selisih antar-rak sesuai kriteria `TOPIK-5.md`. Selain itu, saat pengujian langsung fitur gangguan kipas pada `RACK-03`, pada jam sibuk diurnal suhu rak rekan ikut naik sehingga selisih Delta-T sempat kurang dari `5,0 °C`.
   - *Solusi:* Saya merancang fungsi beban terpadu `_diurnal_load()` dan `rack_load()` di `src/simulator/generator.py` (korelasi `cpu` vs `outlet` naik menjadi `0,9653` di level menit dan `0,9995` di level jam, sedangkan `cpu` vs `it_kwh` level jam mencapai `0,9998`), menambah panel korelasi CPU vs Suhu di `config/grafana/dashboards/historical.json`, menambahkan deteksi Delta-T relatif antar-rak (`> 5,0 °C` di atas rata-rata rak rekan) di `src/streaming/rules.py`, serta mengkalibrasi profil *fan fault* `RACK-03` (`inlet 18,8–19,6 °C`, `outlet 38,2–40,0 °C`, `fan_rpm 1.200–1.800`) agar anomali kipas selalu terdeteksi bahkan saat beban diurnal puncak.

3. **Reprodusibilitas Lintas Mesin, Unduhan JAR Runtime, & Batas Memori Docker:**
   - *Kendala:* Uji *clean boot* mengungkap `JAVA_HOME` di `Dockerfile.spark` hardcoded ke `amd64`, unduhan 11 berkas JAR Spark–Kafka dari Maven terjadi saat *runtime* (~26 detik dan rentan gagal tanpa internet), beberapa layanan Airflow tanpa blok `build:` memicu error `pull access denied`, konsumsi RAM seluruh 12 layanan mencapai `3.917,7 MiB` (puncak `~3,94 GiB`) dengan `airflow-webserver` hampir menyentuh batas awal `768m`, serta *bind mount* `./output` mencampur log simulator kontainer dengan laporan tes di host.
   - *Solusi:* Saya mengubah `Dockerfile.spark` agar symlink Java dinamis mengikuti `dpkg --print-architecture` dan melakukan *pre-fetch* seluruh 11 JAR ke `/opt/spark-jars/` saat `docker build`; menambahkan YAML anchor `x-airflow-build` serta *healthcheck* untuk `airflow-scheduler` dan `airflow-webserver`; menala memori heap Kafka, driver Spark, cache WiredTiger MongoDB, jumlah worker Airflow, serta menaikkan `mem_limit` `airflow-webserver` ke `896m` hingga total pemakaian turun menjadi **`3,49 GiB`** dengan `0` OOM (`Exit 137`); serta mengisolasi output simulator ke named volume `simulator_output:/output`.

4. **Visualisasi Status Alert & Transisi `ACTIVE -> RESOLVED` di Grafana:**
   - *Kendala:* Kolom `Resolved` pada Panel 9 dashboard `dc-realtime` awalnya tampil kosong saat bernilai `NULL`, dan mode demo cepat (`HPC_SURGE_EVERY=1`, `FAN_FAULT_EVERY=1`) membuat alert selalu aktif sehingga transisi pemulihan `RESOLVED` tidak terlihat.
   - *Solusi:* Saya menambahkan *override* pewarnaan sel pada kolom `Status` (`ACTIVE` merah, `RESOLVED` hijau) dan mapping `NULL -> "-"` di `config/grafana/dashboards/realtime.json`, memverifikasi transisi live `ACTIVE -> RESOLVED` dengan setelan `HPC_SURGE_EVERY=2` dan `FAN_FAULT_EVERY=2`, serta mendokumentasikan kedua opsi demo tersebut di `README.md`.

---

## 3. Pembelajaran yang Diperoleh

1. **Keandalan Pipeline Terdistribusi Terletak pada Idempotensi & Urutan Transaksi:** Kesalahan kecil seperti meletakkan publish Kafka sesudah *commit* database atau tidak memberi kunci unik `source_id` pada tabel karantina dapat merusak konsistensi data saat *retry*. Memisahkan catatan *ground truth* simulator dari payload live juga krusial agar evaluasi kualitas data (`213/213` tertangkap, `0` *false positive*) tetap objektif.
2. **Audit dari Kondisi Kosong & Pengujian Otomatis Menemukan Masalah Tersembunyi:** Menjalankan pipeline hanya pada lingkungan yang sudah pernah menyala sering menyembunyikan bug *cold start* (unduhan JAR saat runtime, *race condition* init container, atau perbedaan grain fakta). Suite `96` kasus uji `pytest` dan uji *clean boot* dari nol terbukti jauh lebih efektif menjaga stabilitas saat melakukan kalibrasi akhir.
3. **Kolaborasi Terstruktur & Pemanfaatan AI Generatif Secara Bertanggung Jawab:** Di tengah keterbatasan spesifikasi perangkat keras anggota, pembagian kerja tetap dapat berjalan adil dengan menyatukan infrastruktur inti di satu mesin utama dan menyiapkan tugas komponen yang terisolasi (*unit test* dashboard, *query analitik* warehouse, dan refleksi masing-masing) melalui alur *branch* serta *Pull Request* Git. Selain itu, penggunaan alat bantu AI generatif hanya efektif apabila setiap keluaran kode dan angkanya selalu diuji serta diverifikasi langsung pada sistem nyata.
