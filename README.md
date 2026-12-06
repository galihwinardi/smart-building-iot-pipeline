# Smart Building IoT — End-to-End Data Engineering Pipeline

Final Project mata kuliah **Pemrosesan dan Infrastruktur Data**.

Sistem ini memantau kondisi gedung pintar (suhu, kelembapan, CO₂, dan konsumsi listrik)
dari 20 sensor IoT di 4 lantai, lalu memprosesnya secara **streaming** (real-time) dan
**batch** (rekap periodik) hingga ditampilkan di dashboard.

> 🚧 Dokumen ini akan dilengkapi seiring tahap pengerjaan.

## Prasyarat

- Docker Desktop (alokasi memori minimal 8 GB)
- Git

## Cara Menjalankan

```bash
# 1. Salin template konfigurasi lalu isi password
cp .env.example .env

# 2. Jalankan seluruh layanan
docker compose up -d --build

# 3. Cek status layanan
docker compose ps

# 4. Jalankan seluruh 6 pengujian otomatis (opsional)
python3 tests/run_all_tests.py
```

## Layanan & Alamat

| Layanan | Alamat | Keterangan |
|---|---|---|
| Grafana (Dashboard) | http://localhost:3000 | 2 dashboard auto-provisioned; login `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` dari `.env` |
| Prometheus (Monitoring) | http://localhost:9090 | Metrik Spark Streaming, PostgreSQL, MinIO |
| Apache Airflow UI | http://localhost:8080 | Orkestrasi DAG batch; login dengan `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` dari `.env` |
| Kafka UI | http://localhost:8085 | Login dengan `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` dari `.env` |
| MinIO Console (Data Lake) | http://localhost:9001 | Login dengan `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` dari `.env` |
| Adminer (PostgreSQL UI) | http://localhost:8086 | Server `postgres`, DB `smartbuilding`, login user dari `.env` |
| Spark Web UI | http://localhost:4040 | Memantau eksekusi Spark Structured Streaming |
| Spark Metrics (Prometheus) | http://localhost:8001/metrics | Metrik throughput, latency, dan skor Data Quality |
| Kafka (dari laptop) | `localhost:9094` | Untuk debugging |
| PostgreSQL (dari laptop) | `localhost:5432` | Untuk debugging / SQL client |

## Struktur Repository

```
.
├── docker-compose.yml       # definisi seluruh layanan
├── .env.example             # template konfigurasi (tanpa password asli)
├── simulator/               # simulator sensor IoT -> Kafka
├── raw_archiver/            # consumer Kafka -> MinIO (raw JSONL)
├── spark/
│   ├── Dockerfile           # image Spark 3.5.3 + JAR Kafka, JDBC, Hadoop-AWS (offline)
│   └── jobs/
│       ├── streaming_pipeline.py  # Spark Structured Streaming (ETL, DQ, window 1m, alert)
│       ├── fetch_weather_batch.py # Batch ingestion Open-Meteo REST API -> MinIO & Postgres
│       └── batch_daily_summary.py # Spark Batch: MinIO raw -> agregasi harian + cuaca
├── airflow/
│   ├── Dockerfile           # Apache Airflow 2.10.4 + Spark 3.5.3 runtime
│   └── dags/
│       ├── callbacks.py                   # notifikasi kegagalan/keberhasilan (DB, log, webhook)
│       ├── smartbuilding_batch_dag.py     # DAG utama (@hourly, 5 task, retry 2x)
│       └── smartbuilding_failure_demo_dag.py # DAG uji retry otomatis & notifikasi gagal
├── prometheus/
│   └── prometheus.yml       # konfigurasi scrape Spark, PostgreSQL, MinIO
├── grafana/
│   ├── provisioning/        # auto-provisioning datasource (read-only) & folder dashboard
│   └── dashboards/          # 2 dashboard siap pakai (Analytics & Pipeline Monitoring)
├── tests/
│   └── run_all_tests.py     # automated test suite untuk 6 aspek pengujian wajib
└── postgres/
    └── init/
        ├── 01_schema.sql    # skema tabel (dimensi, clean, quarantine, agregasi)
        └── 02_roles.sh      # RBAC: pipeline_writer & dashboard_reader (read-only)
```

## Arsitektur Penyimpanan (Data Modeling & Storage)

Penyimpanan dibagi menjadi dua lapisan terpisah:

1. **Data Mentah (Raw / Bronze Layer) — MinIO (S3-compatible Object Storage)**
   - Bucket `raw-sensor`: menyimpan seluruh pesan dari Kafka apa adanya (termasuk data kotor) dalam format JSON Lines (`.jsonl`), dipartisi per tanggal dan jam (`dt=YYYY-MM-DD/hr=HH/`).
   - Bucket `raw-weather`: menyimpan respons mentah cuaca dari Open-Meteo REST API (Tahap 4).
   - Alasan pemilihan: cocok untuk data semi-terstruktur bervolume besar, murah, mudah dipartisi untuk dibaca ulang oleh Spark Batch.

2. **Data Olahan (Silver & Gold Layer) — PostgreSQL 16**
   - Menggunakan rancangan *Star Schema*:
     - `dim_sensors`: tabel dimensi 20 sensor & ambang batas tiap jenis ruangan.
     - `sensor_readings_clean`: data sensor bersih hasil validasi & deduplikasi.
     - `sensor_quarantine`: data kotor yang ditolak beserta alasannya (audit Data Quality).
     - `sensor_window_1m` & `sensor_alerts`: hasil agregasi window 1 menit & peringatan real-time.
     - `weather_hourly` & `daily_room_summary`: data cuaca & rekap harian dari Spark Batch.
     - `data_quality_metrics`: metrik skor kualitas data dari waktu ke waktu.
   - **Kontrol Akses (RBAC / Least Privilege)**:
     - `pipeline_writer`: hanya boleh baca/tulis tabel data (bukan superuser).
     - `dashboard_reader`: hanya boleh `SELECT` (read-only) untuk Grafana.

## Sumber Data

### Simulator Sensor (streaming)
Setiap sensor mengirim satu pesan JSON per 2 detik ke topic Kafka `sensor.raw`:

```json
{
  "event_id": "8f0c...uuid",
  "sensor_id": "SNS-R101",
  "room_id": "R101",
  "floor": 1,
  "room_type": "office",
  "event_time": "2026-12-06T09:15:02.123Z",
  "temperature_c": 25.31,
  "humidity_pct": 58.2,
  "co2_ppm": 812.4,
  "power_watt": 2150.7
}
```

| Field | Tipe | Satuan | Rentang normal |
|---|---|---|---|
| temperature_c | float | °C | 15 – 35 |
| humidity_pct | float | % | 20 – 90 |
| co2_ppm | float | ppm | 400 – 2000 |
| power_watt | float | Watt | 0 – 10000 |

Simulator sengaja menyisipkan data kotor (dapat diatur di `.env`) untuk menguji data quality:
`missing` (nilai null), `duplicate` (pesan ganda), `invalid` (nilai mustahil), `bad_format`
(angka berupa teks / timestamp tidak standar).
