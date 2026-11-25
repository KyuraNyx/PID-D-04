# PANDUAN LENGKAP PROYEK AKHIR PEMROSESAN DAN INFRASTRUKTUR DATA (PID)
**Mata Kuliah:** CCE61315 — Pemrosesan dan Infrastruktur Data (PID) Kelas C/D  
**Fakultas / Universitas:** Universitas Brawijaya (BRONE UB)  
**Tenggat Waktu:** Minggu, 6 Desember 2026, 23:59 WIB  
**Topik Terpilih:** **Topik 5 Varian A — Data Center Telemetry (Rak Server)**

---

## DAFTAR ISI
1. [Ringkasan Tugas & Batasan Sistem](#1-ringkasan-tugas--batasan-sistem)
2. [Alasan Pemilihan Topik 5-A (Data Center)](#2-alasan-pemilihan-topik-5-a-data-center)
3. [Arsitektur Pipeline Data & Aliran Komponen](#3-arsitektur-pipeline-data--aliran-komponen)
4. [Daftar 22 Perangkat Simulasi & Skema JSON](#4-daftar-22-perangkat-simulasi--skema-json)
5. [Strategi Injeksi & Penanganan Data Kotor (Dirty Data)](#5-strategi-injeksi--penanganan-data-kotor-dirty-data)
6. [Tantangan Signature (Hotspot ASHRAE & PUE)](#6-tantangan-signature-hotspot-ashrae--pue)
7. [Rancangan Data Warehouse (Star Schema)](#7-rancangan-data-warehouse-star-schema)
8. [Pembagian Peran Tim & Rencana Milestone](#8-pembagian-peran-tim--rencana-milestone)
9. [Panduan Rekayasa AI: Alur Matt Pocock Skills](#9-panduan-rekayasa-ai-alur-matt-pocock-skills)
10. [Strategi Efisiensi Token & Manajemen Konteks](#10-strategi-efisiensi-token--manajemen-konteks)
11. [Strategi Lingkungan Kerja Hybrid (Antigravity Pro + OMP & Cloud Models)](#11-strategi-lingkungan-kerja-hybrid-antigravity-pro--omp--cloud-models)
12. [Strategi 2 Folder: Perencanaan vs Produksi & Standar Git Push](#12-strategi-2-folder-perencanaan-vs-produksi--standar-git-push)
13. [Setup Teknis Dev Container, OMP, & Prompt Grilling Resmi](#13-setup-teknis-dev-container-omp--prompt-grilling-resmi)

---

## 1. RINGKASAN TUGAS & BATASAN SISTEM

### A. Format dan Batasan Teknis
* **Sifat Proyek:** Kelompok (3–4 mahasiswa).
* **Lingkungan Eksekusi:** Wajib berjalan lokal menggunakan **Docker Compose (`docker compose up`)** tanpa ketergantungan pada cloud berbayar. Sistem harus dapat direproduksi ulang di komputer penguji/dosen.
* **Volume Data:**
  * Minimal **20 perangkat simulasi**.
  * Laju pengiriman rata-rata **~1 pesan per detik per perangkat**.
  * Minimal **7 hari data historis** hasil *backfill* untuk konsumsi Data Warehouse dan Airflow DAG.
* **Pengumpulan:** 1 URL repositori GitHub per kelompok (melalui kolom *Online text* di BRONE).

### B. Core Stack Wajib
1. **Simulator:** Script Python (mengirim payload JSON ke broker MQTT, tanpa hardware fisik).
2. **Ingestion & Buffer:** MQTT Broker (Mosquitto/EMQX) $\rightarrow$ MQTT-to-Kafka Bridge $\rightarrow$ Apache Kafka.
3. **Stream Processing:** Apache Spark Structured Streaming (agregasi *windowed* dan deteksi *alert* real-time).
4. **Raw Storage:** MongoDB (menyimpan seluruh raw message JSON).
5. **Master Data:** MySQL (metadata perangkat, relasi rak, threshold).
6. **Batch ETL & Data Quality:** Apache Airflow DAG terjadwal menjalankan script Pandas dengan modul validasi data quality.
7. **Data Warehouse:** Star Schema (minimal 1 tabel fakta & 3 tabel dimensi) menggunakan PostgreSQL atau MySQL.
8. **Dashboard:** Grafana atau Web Flask (visualisasi metrik real-time & tren historis).

---

## 2. ALASAN PEMILIHAN TOPIK 5-A (DATA CENTER)

Dari 5 topik yang disediakan di BRONE:
1. *Topik 1 (Smart Building):* Rumit pada pemodelan baseline multi-dimensi (jam kantor vs libur) & formula z-score.
2. *Topik 2 (Predictive Maintenance):* Sulit karena mewajibkan simulasi degradasi fisik bertahap dan kalkulasi Remaining Useful Life (RUL) dengan regresi linier getaran.
3. *Topik 4 (Fleet Telematics):* Paling kompleks karena membutuhkan generator rute GPS nyata, rumus jarak spasial Haversine, dan poligon geofencing.
4. **Topik 5-A (PILIHAN TERBAIK):**
   * **Metrik Intuitif:** CPU, RAM, suhu inlet/outlet, daya kW, tegangan V.
   * **Kalkulasi Sederhana & Kuat:** Formula PUE (*Power Usage Effectiveness*) murni operasi aritmetika standar:
     $$\text{PUE} = \frac{\text{Total Power Fasilitas}}{\text{Daya IT}}$$
   * **Deteksi Hotspot ASHRAE Jelas:** Cukup memeriksa apakah suhu inlet $> 27\ ^\circ\text{C}$ pada window 5 menit atau delta suhu outlet-inlet $> 20\ ^\circ\text{C}$.

---

## 3. ARSITEKTUR PIPELINE DATA & ALIRAN KOMPONEN

```text
[22 Perangkat: Python Simulator]
               │ (MQTT JSON Topics)
               ▼
      [Eclipse Mosquitto MQTT]
               │
               ▼
    [MQTT-to-Kafka Bridge Container]
               │ (Kafka Topics)
               ▼
         [Apache Kafka]
         │            │
         │            ▼
         │     [MongoDB Container] (Raw Data Collection)
         │            │
         ▼            │ (Daily/Hourly Extraction)
[Spark Structured]    ▼
[    Streaming   ]  [Airflow DAG: Pandas ETL + Data Quality Validation]
         │            ▲
         │            │ (Join Metadata: Kapasitas, Threshold)
         │      [MySQL Master Data]
         │            │
         ▼            ▼
   [Alert Sink /] [PostgreSQL Data Warehouse]
   [Realtime DB ] (Star Schema: Fact + Dimensions)
         │            │
         └─────┬──────┘
               ▼
      [Grafana Dashboard]
```

---

## 4. DAFTAR 22 PERANGKAT SIMULASI & SKEMA JSON

Sistem mensimulasikan **4 Rak Server (Rack-01 s/d Rack-04)** di dalam 1 Ruang Server Utama (*Main Server Room*):

### A. Rincian Perangkat
1. **16 Unit Server Fisik (`srv-r01-01` s/d `srv-r04-04`):** 4 server per rak.
   * Parameter: `cpu_pct`, `mem_pct`, `inlet_temp_c`, `outlet_temp_c`, `fan_rpm`.
2. **4 Unit PDU / Power Distribution Unit (`pdu-r01` s/d `pdu-r04`):** 1 PDU per rak.
   * Parameter: `power_kw`, `current_a`, `voltage_v`.
3. **2 Unit CRAC / Pendingin Ruangan (`crac-01`, `crac-02`):**
   * Parameter: `supply_temp_c`, `power_kw`, `status`.

---

### B. Contoh Format JSON Payload

#### 1. Payload Server (`topic: datacenter/rack/{rack_id}/server/{device_id}`)
```json
{
  "device_id": "srv-r01-01",
  "rack_id": "RACK-01",
  "device_type": "server",
  "timestamp": "2026-11-18T13:30:00Z",
  "metrics": {
    "cpu_pct": 65.4,
    "mem_pct": 72.1,
    "inlet_temp_c": 23.8,
    "outlet_temp_c": 38.2,
    "fan_rpm": 4200
  }
}
```

#### 2. Payload PDU (`topic: datacenter/rack/{rack_id}/pdu/{device_id}`)
```json
{
  "device_id": "pdu-r01",
  "rack_id": "RACK-01",
  "device_type": "pdu",
  "timestamp": "2026-11-18T13:30:00Z",
  "metrics": {
    "power_kw": 3.85,
    "current_a": 16.7,
    "voltage_v": 230.5
  }
}
```

#### 3. Payload CRAC (`topic: datacenter/facility/crac/{device_id}`)
```json
{
  "device_id": "crac-01",
  "room_id": "ROOM-MAIN",
  "device_type": "crac",
  "timestamp": "2026-11-18T13:30:00Z",
  "metrics": {
    "supply_temp_c": 19.5,
    "power_kw": 12.4,
    "status": "RUNNING"
  }
}
```

---

## 5. STRATEGI INJEKSI & PENANGANAN DATA KOTOR (DIRTY DATA)

Simulator menyediakan parameter persentase kesalahan terkontrol (misal: `dirty_rate = 0.05` atau 5% dari total pesan).

| Jenis Data Kotor | Pola Injeksi di Simulator | Deteksi & Penanganan di Pipeline |
| :--- | :--- | :--- |
| **1. Out-of-Range Values** | Mengirim nilai fisik mustahil: `inlet_temp_c = 145.0` atau `cpu_pct = 150` atau `voltage_v = -20`. | Difilter oleh Spark Streaming & Airflow. Nilai anomali dibuang atau dialirkan ke tabel karantina `quarantine_invalid_metrics`. |
| **2. Missing / Null Values** | Field metrik sengaja diset `null` atau dihilangkan dari payload JSON. | Divalidasi oleh modul Data Quality Pandas di Airflow. Lakukan forward-fill atau catat ke log kegagalan kualitas data. |
| **3. Duplicate Messages** | Mengirim pesan dengan `device_id` dan `timestamp` yang persis sama dua kali dalam $\Delta t < 1$ detik. | Deduplikasi menggunakan *composite unique key* (`device_id` + `timestamp`) sebelum dimuat ke Data Warehouse. |

*Output Evaluasi:* Di `laporan.md`, laporkan tabel perbandingan: **Jumlah Disisipkan vs Jumlah Berhasil Dideteksi**.

---

## 6. TANTANGAN SIGNATURE (HOTSPOT ASHRAE & PUE)

### A. Deteksi Hotspot Real-Time (Spark Streaming)
* **Aturan Standar:** Mengacu pada ASHRAE Thermal Guidelines (Batas Rekomendasi Kelas A1: suhu inlet $\le 27\ ^\circ\text{C}$).
* **Kondisi Pemicu Alert:**
  1. Rata-rata `inlet_temp_c` selama window 5 menit $> 27.0\ ^\circ\text{C}$, ATAU
  2. Delta suhu $(\text{outlet\_temp\_c} - \text{inlet\_temp\_c}) > 20.0\ ^\circ\text{C}$ (indikasi kegagalan sirkulasi/kipas).
* **Aksi:** Spark menulis event anomali ke tabel/topik `alert_hotspot` secara *real-time*.

### B. Kalkulasi Metrik PUE Harian & Per Jam (Airflow DAG)
* **Rumus:**
  $$\text{Daya IT (kW)} = \sum_{\text{semua PDU}} \text{power\_kw}$$
  $$\text{Daya Fasilitas (kW)} = \sum_{\text{semua CRAC}} \text{power\_kw} + \text{Overhead Fasilitas (10\%) }$$
  $$\text{Total Daya Fasilitas} = \text{Daya IT} + \text{Daya Fasilitas}$$
  $$\text{PUE} = \frac{\text{Total Daya Fasilitas}}{\text{Daya IT}}$$
* **Interpretasi Industri:**
  * PUE = 1.0 (Ideal sempurna, seluruh daya untuk IT).
  * 1.2 – 1.5 (Sangat efisien / standar data center modern).
  * $> 2.0$ (Tidak efisien / boros pendingin).

---

## 7. RANCANGAN DATA WAREHOUSE (STAR SCHEMA)

### A. Tabel Dimensi
1. **`dim_device`**:
   * `device_key` (PK, Surrogate Key)
   * `device_id` (Natural Key: `srv-r01-01`, `pdu-r01`, dll.)
   * `device_type` (`server`, `pdu`, `crac`)
   * `model_name`
   * `rated_power_kw`
2. **`dim_rack`**:
   * `rack_key` (PK, Surrogate Key)
   * `rack_id` (`RACK-01` s/d `RACK-04`)
   * `room_name` (`Main Server Room`)
   * `max_u_capacity` (42U)
   * `target_temp_c` (22.0)
3. **`dim_time`**:
   * `time_key` (PK, integer: YYYYMMDDHH)
   * `full_timestamp`
   * `hour` (0–23)
   * `day_of_week` (Senin–Minggu)
   * `is_weekend` (Boolean)

### B. Tabel Fakta
1. **`fact_server_metrics` (Grain: 1 menit per server)**:
   * `fact_id` (PK)
   * `device_key` (FK $\rightarrow$ `dim_device`)
   * `rack_key` (FK $\rightarrow$ `dim_rack`)
   * `time_key` (FK $\rightarrow$ `dim_time`)
   * `avg_cpu_pct`
   * `avg_mem_pct`
   * `avg_inlet_temp_c`
   * `avg_outlet_temp_c`
   * `avg_fan_rpm`
   * `is_hotspot` (Boolean)
2. **`fact_facility_power_hourly` (Grain: 1 jam)**:
   * `fact_id` (PK)
   * `time_key` (FK $\rightarrow$ `dim_time`)
   * `total_it_power_kwh`
   * `total_cooling_power_kwh`
   * `total_facility_power_kwh`
   * `pue_ratio`

---

## 8. PEMBAGIAN PERAN TIM & RENCANA MILESTONE

### A. Pembagian Peran 3–4 Mahasiswa
* **Anggota 1 (Simulator & Ingestion):**
  * Script Python simulator 22 perangkat + injeksi 3 jenis data kotor.
  * Setup Docker Mosquitto MQTT & MQTT-to-Kafka Bridge.
  * Backfill script 7 hari data historis.
* **Anggota 2 (Stream Processing & Storage Mentah):**
  * Setup Kafka Broker & MongoDB.
  * Spark Structured Streaming job (windowing 5 menit, filter outlier, alert hotspot real-time).
* **Anggota 3 (Batch ETL & Data Quality):**
  * Setup Apache Airflow & MySQL master data.
  * DAG Airflow: ekstraksi data dari MongoDB, join data referensi, validasi Pandas Data Quality.
  * Kalkulasi metrik PUE per jam.
* **Anggota 4 (Data Warehouse & Visualisasi):**
  * DDL & skema Star Schema di PostgreSQL.
  * Dashboard Grafana: Panel Real-Time (Suhu, Hotspot Alert, utilisasi CPU) & Panel Historis (Tren PUE harian).

### B. Roadmap Penilaian (Milestones)
* **Milestone W1 (Proposal - 7 Poin):** Diagram arsitektur, spesifikasi 22 perangkat, JSON schema, pembagian peran.
* **Milestone W3 (Checkpoint 1 - 8 Poin):** Simulator $\rightarrow$ MQTT $\rightarrow$ Kafka $\rightarrow$ Spark streaming $\rightarrow$ MongoDB raw data.
* **Milestone W5 (Checkpoint 2 - 10 Poin):** Airflow DAG ETL + Data Quality + Star Schema terisi + Grafana Dashboard + Signature challenge berjalan.
* **Final Submission (40 Poin Sistem + 20 Poin Laporan/Demo + 15 Poin Individu):** Pengujian reprodusibilitas via `docker compose up` dan demo live di hadapan dosen.

---

## 9. PANDUAN REKAYASA AI: ALUR MATT POCOCK SKILLS

Repositori lokal laptop Anda sudah dilengkapi dengan paket **27 skill engineering Matt Pocock**. Alur resminya adalah **"Idea $\rightarrow$ Ship"**:

```text
Ide / Masalah
     │
     ▼
[/grill-with-docs] ──▶ Wawancara kritis, menyepakati batas sistem,
                       mencatat terminologi ke GLOSSARY.md & ADR.
     │
     ▼
  [/to-spec]       ──▶ Mengubah riwayat obrolan wawancara menjadi
                       dokumen spesifikasi teknis formal (spec.md).
     │
     ▼
 [/to-tickets]     ──▶ Memecah spesifikasi menjadi tiket kerja mandiri
                       dengan relasi ketergantungan (blocking edges).
     │
   [BATAS KONTEKS: GANTI SESI BARU / CLEAR DI SINI]
     │
     ▼
  [/implement]     ──▶ Mengerjakan tiket satu per satu secara terisolasi
  (+ [/tdd])           menggunakan pendekatan Test-Driven Development.
     │
     ▼
[/code-review]    ──▶ Memeriksa kode berdasarkan kesesuaian Spec & Standar.
     │
     ▼
    [/pr]          ──▶ Menyusun rangkuman perubahan dan bukti demo.
```

---

## 10. STRATEGI EFISIENSI TOKEN & MANAJEMEN KONTEKS

### A. Titik Pergantian Sesi (*Phase Boundary*)
* **Tahap Perencanaan (Satu Sesi Utuh):** Jalankan `/grill-with-docs` $\rightarrow$ `/to-spec` $\rightarrow$ `/to-tickets` dalam **SATU sesi obrolan yang sama** tanpa `/clear`. Ini memastikan AI mempertahankan memori keputusan arsitektur secara utuh.
* **Tahap Koding (Sesi Bersih / Fresh Session):** Tepat setelah berkas tiket terbentuk di repositori, **buka sesi baru** atau jalankan `/clear`.
* Setiap tiket dikerjakan di sesi bersih karena berkas tiket sudah bersifat *self-contained* (berisi latar belakang, acceptance criteria, dan dependensi).

### B. Mengapa `/implement (+ /tdd)` Lebih Hemat Token Dibanding `/implement-spec`?
1. **Tidak Ada Beban Komunikasi Multi-Agent:**
   * `/implement-spec` membangkitkan banyak subagent (Orchestrator, Explorer, Implementer per tiket, Merger) secara paralel. Setiap subagent membawa overhead system prompt dan metadata tools yang berulang, membakar puluhan ribu token hanya untuk koordinasi.
   * `/implement` hanya menggunakan 1 agent langsung, menghemat konsumsi token sebesar **60% hingga 80%**.
2. **Mencegah Konflik Berkas Bersama (*Merge Conflict* di Docker):**
   * Proyek infrastruktur data bergantung pada berkas bersama seperti `docker-compose.yml`, network Docker, dan file `.env`.
   * Jika dijalankan paralel lewat `/implement-spec`, subagent-subagent tersebut rentan saling menimpa port dan konfigurasi Docker.
3. **Pengerjaan Bertahap yang Teruji:**
   * **Tiket 1:** Setup Docker Compose dasar (Mosquitto + Kafka + Zookeeper/KRaft + Mongo).
   * **Tiket 2:** Python Simulator generator & MQTT-Kafka Bridge.
   * **Tiket 3:** Spark Streaming pipeline & Hotspot alert window.
   * **Tiket 4:** MySQL master data & Airflow ETL batch DAG.
   * **Tiket 5:** PostgreSQL Star Schema DDL & Grafana Dashboard.

---

## 11. STRATEGI LINGKUNGAN KERJA HYBRID (ANTIGRAVITY PRO + OMP & CLOUD MODELS)

Anda dapat menerapkan pendekatan **lingkungan kerja hybrid** untuk memisahkan antara fase perencanaan arsitektur tingkat tinggi dan fase eksekusi penulisan kode:

### A. Rincian Pembagian Lingkungan
1. **Antigravity IDE (Plan Pro):**
   * **Peran:** Perencanaan & Wawancara Arsitektur (*Architect & Planner*).
   * **Tugas:** Menjalankan alur skill Matt Pocock (`/grill-with-docs` $\rightarrow$ `/to-spec` $\rightarrow$ `/to-tickets`).
   * **Fokus:** Menguji asumsi batas sistem, mendesain skema pesan & Star Schema, membuat dokumen ADR/GLOSSARY, dan memecah pekerjaan menjadi berkas tiket mandiri (*self-contained*).
2. **AGY IDE + OMP + Cloud Models (Sonnet 5.5, Opus 5.5, DeepSeek v4.1, GPT-6 Sol):**
   * **Peran:** Eksekusi Implementasi Tiket (*Code Implementer*).
   * **Tugas:** Membaca berkas tiket satu per satu dan mengimplementasikan kodenya langsung di workspace proyek.
   * **Fokus:** Menulis script simulator, konfigurasi Docker Compose, pipeline Spark Streaming, DAG Airflow, dan query SQL.

---

### B. Diagram Alur Kerja Hybrid

```text
[FASE 1: Antigravity IDE (Plan Pro)]
1. /grill-with-docs  ──▶ Membedah Topik 5-A, menyepakati arsitektur & trade-off
2. /to-spec          ──▶ Menyusun spesifikasi teknis lengkap (spec.md)
3. /to-tickets       ──▶ Memecah menjadi berkas tiket fisik (.scratch/ / docs/tickets/)
                                │
                                ▼ (Berkas tiket tersimpan di repositori lokal)
[FASE 2: AGY IDE + OMP + Cloud Models (Sonnet, Opus, DeepSeek, GPT-6 Sol)]
4. Ambil Tiket 1     ──▶ Prompt ke Model: "Baca tiket-01.md, implementasikan kodenya"
5. Testing Lokal     ──▶ Jalankan `docker compose up <service>`, pastikan lolos
6. Git Commit        ──▶ Lakukan `git commit -m "feat: implement ticket 1"`
7. Ulangi Tiket 2..5 ──▶ Kerjakan tiket berikutnya hingga seluruh task graph selesai
                                │
                                ▼ (Semua kode terimplementasi & teruji)
[FASE 3: Antigravity IDE (Opsional tapi Direkomendasikan)]
8. /code-review      ──▶ Tinjau kualitas kode terhadap standar repo & kesesuaian Spec
9. /pr               ──▶ Susun laporan submission dan dokumentasi akhir
```

---

### C. Keunggulan Strategis Setup Ini
1. **Portabilitas Tiket (*Contract by Markdown*):**
   * Output dari `/to-tickets` adalah berkas Markdown independen yang memuat tujuan, *Acceptance Criteria*, dan langkah teknis.
   * Model eksternal tidak perlu membaca ratusan baris riwayat obrolan wawancara awal. Model cukup membaca berkas tiket tersebut dan langsung bekerja dengan akurat.
2. **Efisiensi Kuota & Penghematan Biaya:**
   * Kuota Antigravity Pro yang berharga difokuskan pada penalaran (*reasoning*) kritis tingkat tinggi.
   * Eksekusi penulisan kode yang bersifat iteratif dan butuh *trial-error* dialihkan ke cloud models melalui OMP.
3. **Spesialisasi Model Sesuai Kekuatan Masing-Masing:**
   * **Claude Sonnet / Opus:** Sangat unggul untuk script berlogika rumit seperti Spark Streaming windowing dan DAG Airflow dengan *data quality checks*.
   * **DeepSeek:** Sangat cepat, hemat, dan presisi untuk konfigurasi `docker-compose.yml`, Dockerfile, DDL PostgreSQL/MySQL, serta generator data Python.

---

### D. Tiga Rekomendasi Praktis Pelaksanaan
1. **Pilih Opsi "Local Markdown" saat Setup Tracker:**
   Saat menjalankan `/setup-matt-pocock-skills` atau `/to-tickets`, tetapkan issue tracker sebagai **Local Markdown** agar tiket tersimpan sebagai file `.md` fisik di dalam folder repositori proyek (`.scratch/` atau `docs/tickets/`).
2. **Disiplin Satu Tiket, Satu Commit:**
   Setiap kali model coding di OMP selesai mengerjakan satu tiket dan pengujian lokal berhasil, langsung lakukan `git commit`. Hal ini menjaga riwayat perubahan tetap rapi dan memudahkan evaluasi git commit per anggota.
3. **Verifikasi Akhir dengan `/code-review`:**
   Setelah semua tiket selesai diimplementasikan, gunakan kembali Antigravity IDE untuk menjalankan `/code-review` guna memastikan tidak ada kriteria tugas BRONE yang terlewat sebelum proyek dikumpulkan.

---

## 12. STRATEGI 2 FOLDER: PERENCANAAN VS PRODUKSI & STANDAR GIT PUSH

Untuk memastikan pengerjaan rapi, terstruktur, dan tidak ada file internal yang mengotori repositori resmi tugas di GitHub dosen, proyek dibagi menjadi **2 folder utama** dengan pemisahan tugas yang jelas (*Separation of Concerns*):

```text
ai-driven-coding/                                  <-- Root Workspace Laptop / Container
│
├── .agents/skills/                                <-- 39 Paket Skill Matt Pocock (Universal di Root)
│
├── Project Akhir Perencanaan/                     <-- 📁 FOLDER 1: DAPUR ARSITEKTUR & BLUEPRINT
│   │
│   ├── acuan/                                     # 4 Dokumen Acuan Resmi
│   │   ├── README.md                              # Tugas umum perkuliahan PID & skala sistem
│   │   ├── RUBRIK.md                              # Skema penilaian 100 poin + 5 bonus
│   │   ├── TOPIK-5.md                             # Ketentuan Topik 5 Data Center Telemetry
│   │   └── panduan-projek-pid-topik-5a.md         # Rancangan teknis 22 perangkat & PUE
│   │
│   ├── docs/                                      # Dokumen Hasil Wawancara (Grilling)
│   │   ├── GLOSSARY.md                            # Kamus istilah domain (ASHRAE, PUE, Delta-T)
│   │   └── adr/                                   # Architectural Decision Records (Keputusan Desain)
│   │       ├── 001-pemilihan-postgres-untuk-dw.md
│   │       ├── 002-arsitektur-python-bridge.md
│   │       └── 003-aturan-filter-data-kotor.md
│   │
│   ├── spec.md                                    # 📄 Spesifikasi Teknis Formal (Hasil /to-spec)
│   │
│   └── issues/                                    # 🎟️ Tiket Kerja Mandiri (Hasil /to-tickets untuk OMP)
│       ├── 01-docker-compose-infra.md             # Tiket 1: Setup kontainer core stack dasar
│       ├── 02-simulator-dan-mqtt-bridge.md        # Tiket 2: 22 perangkat IoT + bridge ke Kafka
│       ├── 03-spark-streaming-hotspot.md          # Tiket 3: Windowing 5 menit & alert real-time
│       ├── 04-airflow-dag-data-quality.md         # Tiket 4: Batch ETL, validasi kotor, hitung PUE
│       ├── 05-postgres-dw-star-schema.md          # Tiket 5: DDL Star Schema & pemuatan data
│       └── 06-grafana-dashboard-integration.md    # Tiket 6: Visualisasi real-time & historis
│
│
└── Project Akhir/                                 <-- 📁 FOLDER 2: PRODUK JADI (REPOSITORI GITHUB DOSEN)
    │
    ├── docker-compose.yml                         # 🚀 Berjalan utuh dengan satu perintah 'docker compose up'
    ├── .env.example                               # Template kredensial aman (tanpa password pribadi)
    ├── .gitignore                                 # Menyaring volume database & file sampah lokal
    │
    ├── src/                                       # 💻 Seluruh Source Code Sistem
    │   ├── simulator/                             # Generator Python 22 perangkat + data kotor + backfill
    │   │   ├── generator.py
    │   │   ├── dirty_data_injector.py
    │   │   └── backfill_7days.py
    │   ├── bridge/                                # Python MQTT-to-Kafka Bridge
    │   │   ├── bridge.py
    │   │   └── Dockerfile
    │   ├── spark/                                 # PySpark Structured Streaming Job
    │   │   └── streaming_hotspot_job.py
    │   ├── dags/                                  # Apache Airflow DAGs
    │   │   ├── datacenter_etl_dag.py
    │   │   ├── data_quality_checks.py
    │   │   └── pue_calculator.py
    │   ├── sql/                                   # Skrip Inisialisasi Database
    │   │   ├── mysql_init_master.sql              # Master metadata rak & server
    │   │   └── postgres_init_dw.sql               # Star Schema DDL (Fakta + Dimensi)
    │   └── dashboard/                             # Grafana Provisioning & Dashboards JSON
    │       └── dashboards/
    │           ├── datacenter_realtime.json
    │           └── datacenter_historical.json
    │
    ├── refleksi/                                  # 🎓 Nilai Kontribusi Individu (Wajib BRONE)
    │   ├── 22515020XXXX_NamaAnggota1.md
    │   ├── 22515020XXXX_NamaAnggota2.md
    │   └── 22515020XXXX_NamaAnggota3.md
    │
    ├── README.md                                  # Panduan instalasi dan menjalankan sistem dari nol
    ├── laporan.md                                 # 📄 Laporan akhir resmi (Arsitektur, DQ, Analisis, AI)
    ├── slides.pdf                                 # Bahan presentasi kelompok
    └── video-demo.mp4                             # Video demo maksimal 5 menit (atau link di markdown)
```

### A. Standar Ketat Git Push Sesuai Arahan Dosen BRONE
1. **Dilarang Keras Di-push (Sanksi Pengurangan Nilai):**
   * Volume database (folder data fisik Mongo, MySQL, Postgres seperti `mongo_data/`, `mysql_data/`). Data wajib dibangkitkan ulang lewat simulator saat `docker compose up`.
   * Virtual environment & cache (`venv/`, `.venv/`, `__pycache__/`, `node_modules/`).
   * File `.env` berisi kata sandi pribadi.
2. **Tidak Perlu Di-push (Internal Saja):**
   * Folder `.agents/skills` dan berkas tiket kerja perancangan di `Project Akhir Perencanaan/`.
3. **Wajib Di-push:**
   * Seluruh isi folder `Project Akhir/` (`docker-compose.yml`, `README.md`, `laporan.md`, `slides.pdf`, `video-demo`, `refleksi/`, `src/`).

---

## 13. SETUP TEKNIS DEV CONTAINER, OMP, & PROMPT GRILLING RESMI

### A. Konfigurasi Lingkungan Kerja Dev Container & OMP
1. **Runtime:** Dev Container berbasis Linux Node.js 22 dilengkapi **Bun** (`npm install -g bun`).
2. **Agent CLI:** `@oh-my-pi/pi-coding-agent` v19+ terpasang global (`/usr/local/share/npm-global/bin/omp`).
3. **Provider Gateway:** InferHub API (`https://api.inferhub.dev/v1`) terkonfigurasi di `/root/.omp/agent/models.yml` dengan model default:
   * **Default:** `inferhub/cx/gpt-6-sol:high`
   * **Slow / Reasoning:** `inferhub/cc/claude-opus-5-5`
   * **Smol / Fast:** `inferhub/ag/gemini-4-hydrogen`
4. **Keybindings Berguna di OMP:**
   * **`Shift + Tab`**: Mengubah tingkat penalaran (*thinking effort*: `off`, `low`, `medium`, `high`, `max`).
   * **`Ctrl + C`**: Membatalkan proses atau keluar dari OMP.

### B. Alur Eksekusi Perintah Koding OMP (Fase Implementasi)
Setelah seluruh tiket di `Project Akhir Perencanaan/issues/` tercipta, OMP dijalankan di dalam folder `Project Akhir/`:
```bash
cd "/workspaces/ai-driven-coding/Project Akhir"
omp
```
Lalu berikan instruksi per tiket secara berurutan:
> *"Baca tiket `../Project Akhir Perencanaan/issues/01-docker-compose-infra.md`, implementasikan seluruh kodenya di dalam folder ini (`Project Akhir/`), jalankan verifikasi kriteria suksesnya, lalu laporkan statusnya."*

### C. Prompt Resmi Sesi Grilling (Siap Pakai)
Untuk memulai tahap perencanaan arsitektur, salin prompt berikut ke chat Antigravity IDE atau terminal OMP:

```text
/grill-with-docs @"Project Akhir Perencanaan/acuan/README.md" @"Project Akhir Perencanaan/acuan/RUBRIK.md" @"Project Akhir Perencanaan/acuan/TOPIK-5.md" @"Project Akhir Perencanaan/acuan/panduan-projek-pid-topik-5a.md"

Tolong bertindak sebagai Lead Data Architect dan lakukan sesi grilling kritis untuk Proyek Akhir mata kuliah Pemrosesan dan Infrastruktur Data (PID) kelompok kami.

Detail Pelaksanaan:
1. Pilihan Topik: Topik 5 Varian A — Data Center Telemetry (Rak Server: 22 perangkat IoT, deteksi Hotspot ASHRAE, kalkulasi PUE, injeksi 3 jenis data kotor).
2. Strategi Workflow 2 Folder:
   - Seluruh output perencanaan (GLOSSARY.md, ADR, spec.md, dan tiket issues/) disimpan di: `Project Akhir Perencanaan/`.
   - Folder `Project Akhir/` dijaga bersih dan khusus digunakan saat implementasi koding nanti agar siap di-push ke GitHub sesuai format dosen di BRONE.
3. Target Grilling: Uji dan bedah asumsi desain arsitektur kami terhadap kriteria penilaian di RUBRIK.md dan README.md (MQTT -> Kafka -> Spark Streaming -> MongoDB raw -> Airflow DAG & DQ -> PostgreSQL DW -> Grafana).
4. Format Wawancara: Tanyakan per putaran (Round 1, Round 2, dst.) berupa pohon keputusan (Q1, Q2, dst.) lengkap dengan rekomendasi jawaban terbaik (➡️) di setiap nomor.

Mulai sesi wawancara Round 1 sekarang!
```

---
*Dokumen panduan ini telah diperbarui secara komprehensif sesuai kesepakatan arsitektur 2 folder, konfigurasi OMP Dev Container, dan rubrik resmi BRONE UB.*
