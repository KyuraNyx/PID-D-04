# Proyek Akhir Pengolahan dan Integrasi Data

Proyek kelompok penutup mata kuliah PID. Selama 10 minggu Anda telah mempelajari MySQL, MongoDB, ETL-Pandas, data quality, data warehouse, Airflow, batch dan stream processing, Kafka, IoT-Kafka, dan Spark. Proyek ini menggabungkan **seluruh materi tersebut** menjadi satu _pipeline_ data _end-to-end_ untuk sistem siber-fisik.

## Ketentuan Umum

- Kelompok terdiri dari **3–4 mahasiswa**.
- Terdapat **5 topik**, masing-masing dengan **Varian A dan Varian B**. Setiap kelompok mengerjakan satu varian sesuai pemetaan dosen.
- Semua data berasal dari **simulator Python buatan kelompok sendiri**. Tidak memakai perangkat keras fisik.
- Seluruh sistem berjalan **lokal dengan Docker Compose** tanpa layanan cloud berbayar dan harus dapat dijalankan ulang di komputer dosen.
- Dua kelompok pada topik yang sama mengerjakan varian berbeda dan **wajib membangun simulator serta kode masing-masing**.

## Daftar Topik

| No  | Topik                                                  | Varian A              | Varian B              |
| --- | ------------------------------------------------------ | --------------------- | --------------------- |
| 1   | [Smart Building Energy](TOPIK-1.md)                    | Gedung perkantoran    | Rumah sakit           |
| 2   | [Industrial Predictive Maintenance](TOPIK-2.md)        | Lini produksi CNC     | Stasiun pompa air     |
| 3   | [Smart Greenhouse / Precision Agriculture](TOPIK-3.md) | Greenhouse hidroponik | Irigasi lahan terbuka |
| 4   | [Fleet Telematics](TOPIK-4.md)                         | Bus kota              | Truk logistik         |
| 5   | [Data Center / Network Telemetry](TOPIK-5.md)          | Rak server            | Jaringan kampus       |

## Pemetaan Kelompok

Diisi oleh dosen.

| Topik                                 | Varian A   | Varian B   |
| ------------------------------------- | ---------- | ---------- |
| 1 — Smart Building Energy             | PID-C-\_\_ | PID-C-\_\_ |
| 2 — Industrial Predictive Maintenance | PID-C-\_\_ | PID-C-\_\_ |
| 3 — Smart Greenhouse / Agriculture    | PID-C-\_\_ | PID-C-\_\_ |
| 4 — Fleet Telematics                  | PID-C-\_\_ | PID-C-\_\_ |
| 5 — Data Center / Network Telemetry   | PID-C-\_\_ | PID-C-\_\_ |

## Core Stack (Wajib untuk Semua Topik)

```text
Simulator Python ──MQTT──▶ Bridge ──▶ Kafka ──▶ Spark Structured Streaming ──▶ Alert + agregat real-time
                                         │                                          │
                                         ▼                                          ▼
                                   MongoDB (raw)                              Dashboard
                                         │                                 (Grafana / Flask)
                                         ▼                                          ▲
  MySQL (master data) ──▶ Airflow DAG: ETL Pandas + data quality ──▶ Data warehouse (star schema)
```

| Komponen          | Ketentuan                                                             | Modul rujukan                    |
| ----------------- | --------------------------------------------------------------------- | -------------------------------- |
| Simulator         | Python, publish JSON ke MQTT, menyisipkan data kotor                  | `iot-kafka/`                     |
| Ingestion         | MQTT → Kafka (bridge)                                                 | `iot-kafka/`, `stream/`          |
| Stream processing | Spark Structured Streaming: agregasi _windowed_ dan alert real-time   | `spark/`, `batch-stream/`        |
| Raw storage       | MongoDB menyimpan pesan mentah                                        | `mongo/`                         |
| Master data       | MySQL menyimpan data referensi (perangkat, lokasi, ambang batas)      | `Mysql/`                         |
| Batch ETL         | Pandas dengan pemeriksaan dan penanganan data quality                 | `ETL-Pandas/`, `data-quality/`   |
| Orkestrasi        | Airflow DAG terjadwal untuk ETL dan pemuatan warehouse                | `airflow/`                       |
| Data warehouse    | Star schema (minimal 1 tabel fakta, 3 dimensi), PostgreSQL atau MySQL | `Load-data ke warehouse/`        |
| Dashboard         | Grafana atau Flask, menampilkan tampilan real-time **dan** historis   | `iot-kafka/`, `spark/`, `steam/` |

## Skala Minimum

- Minimal **20 perangkat simulasi**.
- Laju sekitar **1 pesan per detik per perangkat**.
- Minimal **7 hari data historis** hasil _backfill_ untuk warehouse dan DAG.
- Minimal **3 jenis data kotor** yang disisipkan simulator secara sengaja dan terkontrol (persentase dapat diatur), dipilih dari:
  - nilai hilang (_missing_/`null`)
  - pesan duplikat
  - nilai di luar rentang fisik (_out-of-range_)
  - pesan terlambat atau tidak berurutan (_late/out-of-order_)
  - format tidak konsisten (satuan, huruf besar-kecil, format waktu)

Pipeline wajib **mendeteksi, melaporkan, dan menangani** setiap jenis data kotor tersebut. Laporan harus menyebutkan berapa yang disisipkan dan berapa yang tertangkap.

## Tantangan Signature

Setiap varian memiliki satu **tantangan signature** khas domain (lihat berkas topik). Tantangan ini dikerjakan dengan metode **berbasis aturan atau statistik** (ambang batas, z-score, rata-rata bergerak, tren linear). Model machine learning bersifat **opsional sebagai bonus**.

## Streaming hotspot (tiket 03)

Jalankan `docker compose --env-file .env.example up -d --build` setelah mengganti kredensial dalam `.env` untuk instalasi yang bukan lokal. Service `archive` menyimpan seluruh byte payload dari `telemetry.servers`, `telemetry.pdus`, dan `telemetry.cracs` ke MongoDB `raw_documents.raw_telemetry` (nama database mengikuti `MONGO_DB`), beserta `arrival_timestamp`, topic, partition, offset, key, dan timestamp Kafka. Offset baru di-commit setelah bulk write sukses; indeks unik koordinat Kafka menghindari duplikasi saat replay.

Listener Kafka eksternal di `docker-compose.yml` diiklankan sebagai `127.0.0.1:${KAFKA_EXTERNAL_PORT:-9094}` dan port host secara default terikat ke `127.0.0.1`: klien pada mesin yang sama dapat mengaksesnya, tetapi klien jarak jauh tidak. Mengubah `BIND_ADDRESS` saja tidak cukup, karena setelah bootstrap Kafka mengarahkan klien ke alamat *advertised listener*. Jika akses jarak jauh diperlukan, ubah juga bagian `EXTERNAL` pada `KAFKA_ADVERTISED_LISTENERS` menjadi IP atau nama DNS yang dapat dijangkau klien, lalu buat ulang service Kafka agar konfigurasi berlaku. Batasi akses jaringan dan gunakan autentikasi/enkripsi sebelum mengekspos Kafka di luar mesin lokal; service antar-container tetap memakai `kafka:9092`.

Service `hotspot` memakai Spark Structured Streaming dan checkpoint persisten di volume `spark_checkpoints`. Event time berasal dari `timestamp` payload; input server yang tidak valid diabaikan untuk perhitungan hotspot, tetapi tetap diarsipkan. Watermark 5 menit membatasi state window 5 menit dengan slide 1 menit. Mode `update` menerbitkan hasil segera tiap microbatch 1 detik, bukan menunggu window ditutup. Ambang batas: `avg(inlet_temp_c) > 27.0` atau `max(outlet_temp_c - inlet_temp_c) > 20.0`. Hasil masuk ke PostgreSQL `alert_hotspot` (upsert per rack dan awal window) serta Kafka `alerts.hotspot`. Pengiriman Kafka bersifat *at-least-once* pada replay microbatch; consumer alert dapat melakukan deduplikasi dengan pasangan `(rack_id, window_start)`.

Spark juga menghitung rata-rata inlet, outlet, Delta-T, CPU, memori, dan fan per rak dalam window tumbling 1 menit, lalu meng-upsert `streaming_rack_metrics` (checkpoint `rack_minute_v2`, mulai dari offset terbaru). Perubahan schema state agregasi tidak kompatibel dengan checkpoint `rack_minute` lama, jadi query baru memakai lokasi terpisah tanpa menghapus checkpoint lama; window historis tidak diisi ulang. Panel suhu 2–5 dan panel CPU/memori/fan 6–8 di Grafana memakai tabel ini; grafik CPU/memori/fan sekarang merupakan rata-rata **per rak**, bukan per server. Kolom CPU/memori/fan pada window lama bisa NULL sampai microbatch berikutnya meng-upsert window tersebut.

Untuk memeriksa runtime: `docker compose --env-file .env.example logs -f archive hotspot`. Startup pertama Spark membutuhkan unduhan konektor Kafka dari Maven; konektor disimpan dalam volume `spark_ivy`. Jangan menghapus volume checkpoint saat streaming berlangsung.

## Warehouse historis (tiket 04)

`schema-init` menjalankan `src/warehouse/schema.sql` dan `src/streaming/schema.sql` secara idempoten setelah PostgreSQL sehat; Spark membaca migrasi streaming dari berkas SQL yang sama, dan menunggu `schema-init` selesai. `backfill` lalu memuat **168 jam UTC terakhir sebelum jam berjalan** (atau mulai dari `BACKFILL_START_ISO`, harus berzona waktu dan sejajar jam), satu pesan per menit untuk masing-masing 22 perangkat, langsung ke `raw_telemetry` dan mengisi tiga dimensi serta dua tabel fakta. Jendela yang selesai dicatat di `bootstrap_window` dan dipakai `etl-bootstrap`. Data Mongo backfill memakai `_id` deterministik dan koordinat Kafka sintetis `partition=-1` dengan `offset` dari waktu absolut dan indeks perangkat, sehingga jendela yang bergeser tidak bertabrakan dengan run sebelumnya maupun archival live; rerun hanya menyisipkan raw yang belum ada dan `etl-bootstrap` membangun ulang fakta jam lama dari raw yang dipertahankan. Fakta server memiliki grain `(device_key, minute_timestamp)` dan mereferensikan dimensi jam melalui `time_key`; fakta fasilitas memiliki grain satu baris per jam. PUE dihitung dari energi PDU dan CRAC per jam: `(IT + cooling) × 1.10 / IT`. Jalankan ulang bootstrap dengan `docker compose --env-file .env.example up -d schema-init backfill etl-bootstrap`; upsert/deduplikasi menjaga agar data historis tidak berlipat. Jangan menjalankan ulang backfill bersamaan dengan ETL untuk jam yang sama. Data dari jendela lama tetap tersimpan, tetapi dashboard historis (`now-7d`) hanya menampilkan 7 hari terakhir, dan backfill bukan pengganti ETL per jam: setelah bootstrap, DAG menambah jam berikutnya.

Untuk demo singkat, set `HPC_SURGE_EVERY` di `.env` (kosong = default 10, lonjakan ~10% waktu) lalu `docker compose up -d simulator`. Lonjakan RACK-02 mengisi satu blok 5 menit epoch-aligned dari tiap N blok. Alert Spark memerlukan rata-rata inlet 5 menit > 27 C. Perkiraan dari desain jendela (belum diukur): dengan `1` (lonjakan terus-menerus) alert muncul dalam sekitar 1 menit setelah simulator mulai; dengan `2`, alert muncul menjelang akhir tiap blok lonjakan dan bisa menunggu hingga sekitar 9 menit pada kasus terburuk, sehingga tidak cocok untuk demo 3–5 menit.

Simulator menghentikan telemetri `srv-r03-04` pada 150 detik pertama setiap siklus 1800 detik (selaras epoch UTC) serta mencatat setiap kejadian outage ke `dirty_injection_ground_truth.json` (`dropout_count` dan `dropout_events`); 21 perangkat lain tetap aktif. Atur `SIM_DROPOUT_INTERVAL_S`, `SIM_DROPOUT_DURATION_S`, dan `SIM_DROPOUT_DEVICE` di `.env`, lalu jalankan `docker compose up -d --build simulator` untuk menerapkan konfigurasi/kode baru (`restart` saja tidak membangun image atau memperbarui environment). Durasi harus kurang dari interval dan lebih dari 120 detik agar watchdog dapat melihat status `SILENT`; pemeriksaan watchdog setiap 15 detik, lalu status berubah `RECOVERED` setelah telemetri kembali diproses. Untuk demo, pilih interval yang memberi jendela pemulihan memadai (mis. `SIM_DROPOUT_INTERVAL_S=300`, `SIM_DROPOUT_DURATION_S=150`) dan amati `docker compose logs -f simulator hotspot` serta tabel `alert_device_heartbeat`.

## Airflow ETL dan master metadata (tiket 05)

`master-init` membuat dan mengisi tabel `master_racks`, `master_devices`, `master_thresholds` di MySQL; nilai threshold yang diubah operator tidak ditimpa saat restart. `etl-bootstrap` otomatis mengekstrak tepat jendela 7 hari yang dicatat `backfill` di tabel `bootstrap_window`, kemudian DAG aktif `warehouse_etl` menjalankan ETL setiap jam (`@hourly`, UTC). Airflow tersedia di `http://127.0.0.1:8080` dengan akun dari `AIRFLOW_ADMIN_USER` dan `AIRFLOW_ADMIN_PASSWORD` di `.env` (ganti kredensial contoh sebelum akses nonlokal). ETL membaca event time dari Mongo, mengkarantina record invalid dengan `failure_reason` dan `source_id` idempoten, memadukan metadata MySQL, lalu membangun fakta per menit dan per jam secara atomik. View `facility_pue_daily` menghitung PUE harian sebagai total energi fasilitas dibagi total energi IT, bukan rerata PUE per jam.

Rumus PUE mempertahankan daya sensor simulator: `1.10 × (ΣPDU + ΣCRAC) / ΣPDU`. Model saat ini menghasilkan PDU 3,5–5,0 kW per rak dan CRAC 1,5–2,5 kW per unit, sehingga rentang teoretis PUE adalah sekitar 1,265–1,493 untuk empat PDU dan dua CRAC. Data volume lama yang dihasilkan model sensor berbeda tetap valid bila perhitungan faktanya cocok dengan raw; PUE >2,2 adalah sinyal inefisiensi, bukan kegagalan ETL. Jangan ubah raw/fakta lama untuk memaksa nilai ke rentang model baru.

## Milestone

Setiap milestone diperiksa dengan daftar _pass/fail_.

| Minggu | Milestone    | Item yang diperiksa                                                                                                                                          |
| ------ | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| W1     | Proposal     | 1. Diagram arsitektur · 2. Daftar perangkat dan skema pesan · 3. Pembagian peran · 4. Varian yang dikerjakan                                                 |
| W3     | Checkpoint 1 | 1. Simulator publish ke MQTT → Kafka · 2. Spark streaming menghasilkan agregat _windowed_ · 3. Data mentah masuk MongoDB                                     |
| W5     | Checkpoint 2 | 1. Airflow DAG menjalankan ETL dengan data quality · 2. Warehouse star schema terisi · 3. Dashboard real-time dan historis · 4. Tantangan signature berjalan |
| W6     | Final        | 1. Demo penuh · 2. Laporan · 3. Slide dan video demo · 4. Refleksi individu                                                                                  |

## Pembagian Peran (Disarankan)

| Peran                        | Tanggung jawab utama                               |
| ---------------------------- | -------------------------------------------------- |
| Ingestion & Streaming        | Simulator, MQTT, Kafka, Spark Structured Streaming |
| Storage & Warehouse          | MongoDB, MySQL, desain dan pemuatan star schema    |
| Orchestration & Data Quality | Airflow DAG, ETL Pandas, pemeriksaan data quality  |
| Dashboard & Integration      | Dashboard, Docker Compose, integrasi end-to-end    |

Untuk kelompok 3 orang, dua peran boleh digabung. Peran bersifat saran, tetapi **setiap anggota wajib memiliki minimal satu komponen** yang terlihat dari riwayat commit Git.

## Berkas yang Dikumpulkan

```text
PID-C-XX/
├── docker-compose.yml       # sistem berjalan dengan `docker compose up`
├── README.md                # langkah menjalankan dari nol
├── laporan.md               # arsitektur, skema, temuan data quality, analisis
├── slides.pdf
├── video-demo.(mp4|link)    # maksimal 5 menit, cadangan bila demo langsung gagal
├── refleksi/                # satu berkas per anggota: NIM_Nama.md
└── src/ ...                 # simulator, bridge, spark, dags, dashboard, sql
```

`laporan.md` minimal memuat: diagram arsitektur, skema pesan, star schema, ringkasan data quality (disisipkan vs. tertangkap), hasil tantangan signature, tiga temuan berbasis data, dan pernyataan penggunaan AI.

Jangan mengumpulkan volume database, virtual environment, atau kata sandi pribadi. Gunakan `.env.example` untuk kredensial.

## Kebijakan AI Generatif

AI generatif **boleh digunakan dengan pengungkapan**. Cantumkan di `laporan.md` bagian mana yang dibantu AI dan alat apa yang dipakai. Setiap anggota harus mampu menjelaskan komponen miliknya saat sesi tanya jawab; ketidakmampuan menjelaskan memengaruhi nilai kontribusi individu.

## Penilaian

Lihat [RUBRIK.md](RUBRIK.md).
