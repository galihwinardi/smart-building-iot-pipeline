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
```

## Layanan & Alamat

| Layanan | Alamat | Keterangan |
|---|---|---|
| Kafka UI | http://localhost:8085 | Login dengan `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` dari `.env` |
| Kafka (dari laptop) | `localhost:9094` | Untuk debugging |

## Struktur Repository

```
.
├── docker-compose.yml     # definisi seluruh layanan
├── .env.example           # template konfigurasi (tanpa password asli)
└── simulator/             # simulator sensor IoT -> Kafka
```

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
