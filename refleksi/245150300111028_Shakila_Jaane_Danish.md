# Refleksi Individu — Proyek Akhir PID

- **Nama:** Shakila Jaane Danish
- **NIM:** 245150300111028
- **Kode Peserta / Kelompok:** PID-D-20 / PID-D-04
- **Topik:** Topik 5 Varian A — Data Center Telemetry (Rak Server)

## 1. Kontribusi pada Proyek
Pada tahap awal proyek—mulai dari perancangan arsitektur, penyusunan konfigurasi Docker Compose, simulator, alur streaming, ETL, hingga integrasi sistem—pengerjaan dilakukan secara bersama-sama dalam satu perangkat utama (laptop Hayqal) agar seluruh container dan pipeline dapat berjalan terpusat serta teruji secara *end-to-end*.

Setelah sistem inti berjalan stabil, saya melanjutkan pengerjaan tugas tambahan dan kontribusi mandiri melalui akun GitHub saya, yaitu:
1. Membuat unit test validasi struktur konfigurasi dashboard Grafana pada `src/tests/test_dashboards.py` untuk memastikan 12 panel real-time (`dc-realtime`) dan 11 panel historis (`dc-historical`) valid secara JSON, terhubung ke datasource `dw-postgres`, serta memuat panel wajib topik.
2. Mendalami pembacaan Dashboard Real-Time Grafana (suhu inlet/outlet/Delta-T, PUE berjalan, status alert hotspot `INLET` vs `DELTA_T`, transisi `ACTIVE`/`RESOLVED`, serta watchdog heartbeat `SILENT`/`RECOVERED`) dan memaparkannya pada bagian demo kelompok.
3. Menyusun refleksi individu ini melalui Pull Request terpisah.

## 2. Kendala yang Dihadapi & Solusinya
Kendala utama yang saya hadapi adalah memahami bagaimana data mentah dari simulator melewati MQTT, Kafka, dan Spark Structured Streaming hingga akhirnya tampil di panel Grafana secara real-time, serta membedakan dua kondisi alert hotspot (`INLET` akibat lonjakan suhu masuk pada `RACK-02` dan `DELTA_T` relatif antar-rak pada `RACK-03`). Selain itu, karena sistem utama dijalankan di satu perangkat bersama, saya perlu memastikan perubahan tambahan yang saya buat melalui GitHub tidak mengganggu konfigurasi dashboard maupun pipeline yang sudah ada. Solusinya adalah berdiskusi dan meninjau langsung alur sistem saat sesi bersama, lalu mengisolasi kontribusi kode saya dalam berkas test statis (`test_dashboards.py`) via branch dan Pull Request.

## 3. Pembelajaran yang Diperoleh
Melalui proyek ini saya belajar bagaimana seluruh komponen PID—mulai dari ingestion streaming hingga visualisasi dashboard—saling terhubung dalam satu stack Docker Compose. Saya juga memahami pentingnya pengujian otomatis (`pytest`) untuk menjaga agar struktur konfigurasi dashboard JSON tetap konsisten, serta mempraktikkan kolaborasi Git melalui mekanisme *branch* dan *Pull Request*.
