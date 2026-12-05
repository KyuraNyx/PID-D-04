# Refleksi Individu — Proyek Akhir PID

- **Nama:** Lionel Dmitri Siahaan
- **NIM:** 245150307111046
- **Kelompok:** `PID-D-04` (Kelas D)
- **Kode Peserta:** `PID-D-02`
- **Topik:** Topik 5 Varian A — Data Center Telemetry (Rak Server)

---

## 1. Kontribusi pada Proyek

Pada tahap awal proyek, pengembangan arsitektur, konfigurasi Docker Compose, simulator, pipeline streaming, ETL, hingga Data Warehouse dilakukan secara bersama-sama menggunakan perangkat utama kelompok agar seluruh sistem dapat berjalan dan diuji secara terintegrasi.

Setelah sistem utama tersedia, saya berfokus pada pengembangan dan analisis komponen Data Warehouse melalui beberapa kontribusi berikut:

1. **Analytical Warehouse Queries (`src/warehouse/queries.sql`):** Menyusun empat query analitik read-only untuk mengidentifikasi rak dengan masalah hotspot tertinggi, menganalisis tren PUE harian, melihat korelasi beban CPU dengan suhu dan konsumsi daya fasilitas, serta merekapitulasi data invalid yang masuk ke tabel karantina ETL.
2. **Historical Analytics Grafana (`dc-historical`):** Mempelajari dashboard historis tujuh hari, khususnya visualisasi peringkat rak bermasalah, tren PUE, korelasi CPU terhadap suhu dan daya, serta hasil proses karantina ETL sebagai persiapan demonstrasi kelompok.
3. **Dokumentasi Kontribusi Individu:** Menyusun refleksi dan mengelola perubahan kedua file tugas melalui branch dan Pull Request menggunakan akun GitHub pribadi.

## 2. Kendala yang Dihadapi & Solusinya

1. **Memahami Relasi dan Granularitas Data Warehouse:**
   - *Kendala:* Memahami perbedaan tingkat pencatatan data antara `fact_server_metrics` yang memiliki granularitas per server per menit dan `fact_facility_power_hourly` yang mencatat konsumsi daya per jam.
   - *Solusi:* Mempelajari struktur Star Schema pada `schema.sql`, memahami hubungan tabel fakta melalui `dim_time`, serta meninjau kembali penggunaan JOIN dan GROUP BY agar query analitik dapat menggabungkan data secara tepat.

2. **Memahami Tujuan dan Interpretasi Query Analitik:**
   - *Kendala:* Tidak cukup hanya menyusun query, tetapi juga perlu memahami arti hasil analisis seperti hotspot, PUE, korelasi CPU–suhu–daya, dan kategori data invalid.
   - *Solusi:* Mempelajari fungsi setiap tabel dan kolom yang digunakan serta menghubungkan hasil query dengan panel pada Dashboard Historical 7 Hari.

## 3. Pembelajaran yang Diperoleh

1. Memahami penerapan Star Schema dalam Data Warehouse, termasuk hubungan tabel fakta dan dimensi untuk mendukung analisis data historis.
2. Memperdalam penggunaan SQL, khususnya JOIN, agregasi, GROUP BY, FILTER, dan fungsi numerik untuk menghasilkan informasi analitik dari data server.
3. Memahami hubungan antara proses ETL, karantina data invalid, perhitungan PUE, dan visualisasi Grafana.
4. Memperoleh pengalaman menggunakan Git branch dan Pull Request untuk mengelola kontribusi individu tanpa mengganggu sistem utama kelompok.