"""
Sensor Simulator — Smart Building IoT
=====================================
Mensimulasikan sensor IoT di setiap ruangan gedung. Tiap sensor mengirim
pembacaan suhu, kelembapan, CO2, dan konsumsi listrik ke Apache Kafka.

Pola data dibuat realistis:
  - Suhu naik di siang hari dan saat ruangan ramai.
  - CO2 naik saat jam kerja (banyak orang bernapas di ruangan).
  - Listrik tinggi saat jam kerja, rendah di malam hari / akhir pekan.
  - Ruang server selalu dingin dan konsumsi listriknya tinggi.

Untuk menguji Data Quality, simulator SENGAJA menyisipkan data kotor:
  - missing    : salah satu nilai sensor kosong (null)
  - duplicate  : pesan yang sama dikirim dua kali (event_id sama)
  - invalid    : nilai mustahil (mis. suhu 999 C, kelembapan 150%)
  - bad_format : format salah (angka berupa teks "24,5", timestamp tidak standar)
Pipeline di tahap berikutnya harus mampu mendeteksi dan menangani data ini.
"""

import json
import logging
import math
import os
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

# ---------------------------------------------------------------------------
# Konfigurasi (dibaca dari environment variable, lihat .env.example)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
INTERVAL = float(os.getenv("SIM_INTERVAL_SECONDS", "2"))
FLOORS = int(os.getenv("SIM_FLOORS", "4"))
ROOMS_PER_FLOOR = int(os.getenv("SIM_ROOMS_PER_FLOOR", "5"))
P_MISSING = float(os.getenv("SIM_P_MISSING", "0.03"))
P_DUPLICATE = float(os.getenv("SIM_P_DUPLICATE", "0.02"))
P_INVALID = float(os.getenv("SIM_P_INVALID", "0.02"))
P_BAD_FORMAT = float(os.getenv("SIM_P_BAD_FORMAT", "0.01"))

WIB = timezone(timedelta(hours=7))  # zona waktu gedung (Asia/Jakarta)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | simulator | %(message)s",
)
log = logging.getLogger("simulator")

# ---------------------------------------------------------------------------
# Profil tiap jenis ruangan
#   base_temp : suhu dasar (C)        co2_load : tambahan CO2 saat penuh (ppm)
#   base_power: listrik dasar (W)     power_load: tambahan listrik saat penuh (W)
# ---------------------------------------------------------------------------
ROOM_PROFILES = {
    "office":  {"base_temp": 24.0, "co2_load": 600,  "base_power": 300,  "power_load": 2500},
    "meeting": {"base_temp": 23.5, "co2_load": 1000, "base_power": 150,  "power_load": 1200},
    "server":  {"base_temp": 19.0, "co2_load": 50,   "base_power": 6000, "power_load": 800},
    "lobby":   {"base_temp": 26.0, "co2_load": 300,  "base_power": 400,  "power_load": 600},
    "pantry":  {"base_temp": 25.5, "co2_load": 400,  "base_power": 200,  "power_load": 1800},
}
ROOM_TYPE_BY_INDEX = ["office", "office", "meeting", "pantry", "lobby"]


def build_sensors():
    """Membuat daftar sensor: 1 sensor per ruangan."""
    sensors = []
    for floor in range(1, FLOORS + 1):
        for idx in range(1, ROOMS_PER_FLOOR + 1):
            room_type = ROOM_TYPE_BY_INDEX[(idx - 1) % len(ROOM_TYPE_BY_INDEX)]
            if floor == 1 and idx == ROOMS_PER_FLOOR:
                room_type = "server"  # satu ruang server di lantai 1
            room_id = f"R{floor}{idx:02d}"
            sensors.append({
                "sensor_id": f"SNS-{room_id}",
                "room_id": room_id,
                "floor": floor,
                "room_type": room_type,
            })
    return sensors


def occupancy_factor(now_wib: datetime) -> float:
    """Tingkat keramaian gedung (0 = kosong, 1 = penuh) berdasarkan jam & hari."""
    hour = now_wib.hour + now_wib.minute / 60
    is_weekday = now_wib.weekday() < 5
    if is_weekday and 8 <= hour < 17:
        return 0.6 + 0.4 * math.sin(math.pi * (hour - 8) / 9)
    return 0.05


def generate_reading(sensor: dict, now_utc: datetime) -> dict:
    """Menghasilkan satu pembacaan sensor yang 'bersih' (normal)."""
    p = ROOM_PROFILES[sensor["room_type"]]
    now_wib = now_utc.astimezone(WIB)
    hour = now_wib.hour + now_wib.minute / 60
    occ = occupancy_factor(now_wib) * random.uniform(0.8, 1.1)
    if sensor["room_type"] == "server":
        occ = 0.5  # ruang server tidak tergantung jam kerja

    daily_wave = 2.0 * math.sin(2 * math.pi * (hour - 9) / 24)  # siang lebih panas
    temperature = p["base_temp"] + daily_wave + 1.5 * occ + random.gauss(0, 0.3)
    humidity = 60 - (temperature - 24) * 1.5 + random.gauss(0, 2)
    co2 = 420 + p["co2_load"] * occ + random.gauss(0, 25)
    power = p["base_power"] + p["power_load"] * occ + random.gauss(0, p["base_power"] * 0.05)

    return {
        "event_id": str(uuid.uuid4()),
        "sensor_id": sensor["sensor_id"],
        "room_id": sensor["room_id"],
        "floor": sensor["floor"],
        "room_type": sensor["room_type"],
        "event_time": now_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "temperature_c": round(temperature, 2),
        "humidity_pct": round(max(20.0, min(90.0, humidity)), 2),
        "co2_ppm": round(max(400.0, co2), 1),
        "power_watt": round(max(0.0, power), 1),
    }


METRICS = ["temperature_c", "humidity_pct", "co2_ppm", "power_watt"]


def make_missing(r: dict) -> dict:
    r[random.choice(METRICS)] = None
    return r


def make_invalid(r: dict) -> dict:
    choice = random.choice(METRICS)
    r[choice] = {
        "temperature_c": random.choice([999.9, -60.0]),
        "humidity_pct": random.choice([150.0, -5.0]),
        "co2_ppm": random.choice([-1.0, 99999.0]),
        "power_watt": -250.0,
    }[choice]
    return r


def make_bad_format(r: dict, now_utc: datetime) -> dict:
    if random.random() < 0.5:
        # angka ditulis sebagai teks dengan koma (format Indonesia)
        metric = random.choice(METRICS)
        if r[metric] is not None:
            r[metric] = str(r[metric]).replace(".", ",")
    else:
        # timestamp dalam format non-standar (bukan ISO 8601)
        r["event_time"] = now_utc.astimezone(WIB).strftime("%d/%m/%Y %H:%M:%S")
    return r


class Stats:
    def __init__(self):
        self.sent = 0
        self.failed = 0
        self.by_type = {"clean": 0, "missing": 0, "duplicate": 0, "invalid": 0, "bad_format": 0}


stats = Stats()
running = True


def handle_stop(signum, frame):
    global running
    log.info("Sinyal berhenti diterima, menutup simulator...")
    running = False


def on_delivery(err, msg):
    """Callback dari Kafka: dipanggil setelah pesan berhasil/gagal terkirim."""
    if err is not None:
        stats.failed += 1
        log.error("Gagal mengirim pesan ke Kafka: %s", err)
    else:
        stats.sent += 1


def main():
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "sensor-simulator",
        "acks": "all",              # tunggu konfirmasi broker -> data tidak hilang
        "linger.ms": 50,            # kumpulkan pesan sebentar agar efisien
        "retries": 10,              # coba ulang otomatis bila broker sementara gagal
        "retry.backoff.ms": 500,
    })

    sensors = build_sensors()
    log.info("Simulator mulai: %d sensor, interval %.1fs, topic '%s', broker %s",
             len(sensors), INTERVAL, TOPIC, KAFKA_BOOTSTRAP)

    last_report = time.time()
    while running:
        now_utc = datetime.now(timezone.utc)
        for sensor in sensors:
            reading = generate_reading(sensor, now_utc)

            # Sisipkan data kotor secara acak
            roll = random.random()
            kind = "clean"
            if roll < P_MISSING:
                reading, kind = make_missing(reading), "missing"
            elif roll < P_MISSING + P_INVALID:
                reading, kind = make_invalid(reading), "invalid"
            elif roll < P_MISSING + P_INVALID + P_BAD_FORMAT:
                reading, kind = make_bad_format(reading, now_utc), "bad_format"

            payload = json.dumps(reading).encode("utf-8")
            # key = sensor_id -> data dari sensor yang sama selalu masuk partisi yang sama (urutan terjaga)
            producer.produce(TOPIC, key=sensor["sensor_id"], value=payload, callback=on_delivery)
            stats.by_type[kind] += 1

            if random.random() < P_DUPLICATE:
                producer.produce(TOPIC, key=sensor["sensor_id"], value=payload, callback=on_delivery)
                stats.by_type["duplicate"] += 1

        producer.poll(0)  # proses callback pengiriman

        if time.time() - last_report >= 30:
            log.info("Statistik: terkirim=%d gagal=%d komposisi=%s",
                     stats.sent, stats.failed, stats.by_type)
            last_report = time.time()

        time.sleep(INTERVAL)

    log.info("Mengirim sisa pesan di buffer...")
    producer.flush(10)
    log.info("Simulator berhenti. Total terkirim=%d gagal=%d", stats.sent, stats.failed)


if __name__ == "__main__":
    main()
