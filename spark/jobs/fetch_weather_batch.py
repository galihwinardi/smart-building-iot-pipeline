"""
Batch Ingestion: Open-Meteo REST API -> MinIO (Raw) & PostgreSQL (Processed)
============================================================================
Mengambil data cuaca luar ruangan ASLI (per jam) dari Open-Meteo Public API
(tanpa API key) untuk lokasi gedung (default: Malang, Indonesia).

Alur ETL:
  1. Extract : HTTP GET ke Open-Meteo API dengan retry otomatis (3x backoff).
  2. Raw Lake: Simpan respons JSON mentah apa adanya ke MinIO bucket `raw-weather`
               dipartisi per tanggal: `dt=YYYY-MM-DD/weather_<city>_<ts>.json`.
  3. Transform & Validate: Parse array hourly, validasi rentang nilai wajar.
  4. Load    : UPSERT ke tabel PostgreSQL `weather_hourly` (idempotent).
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone

import boto3
import psycopg2
import requests
from psycopg2.extras import execute_values

# ---------------------------------------------------------------------------
# Konfigurasi dari environment variable
# ---------------------------------------------------------------------------
WEATHER_CITY = os.getenv("WEATHER_CITY", "Malang")
WEATHER_LAT = os.getenv("WEATHER_LAT", "-7.9797")
WEATHER_LON = os.getenv("WEATHER_LON", "112.6304")
OPEN_METEO_URL = os.getenv("OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_RAW_WEATHER", "raw-weather")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "smartbuilding")
PG_USER = os.getenv("DB_PIPELINE_USER", "pipeline_writer")
PG_PASS = os.getenv("DB_PIPELINE_PASSWORD", "")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | weather-batch | %(message)s",
)
log = logging.getLogger("weather-batch")


def fetch_open_meteo(max_retries: int = 3) -> dict:
    """Mengambil data cuaca per jam dari Open-Meteo dengan mekanisme retry."""
    params = {
        "latitude": WEATHER_LAT,
        "longitude": WEATHER_LON,
        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        "timezone": "UTC",
        "past_days": 1,
        "forecast_days": 1,
    }

    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            log.info(
                "Mengambil data cuaca %s (%s, %s) dari Open-Meteo (percobaan %d/%d)...",
                WEATHER_CITY, WEATHER_LAT, WEATHER_LON, attempt, max_retries,
            )
            resp = requests.get(OPEN_METEO_URL, params=params, timeout=15)
            resp.raise_for_status()
            data = resp.json()
            if "hourly" not in data or "time" not in data["hourly"]:
                raise ValueError("Respons Open-Meteo tidak memiliki field 'hourly.time'")
            return data
        except Exception as exc:
            last_err = exc
            log.warning("Gagal mengambil data cuaca (percobaan %d): %s", attempt, exc)
            if attempt < max_retries:
                time.sleep(2 ** attempt)

    raise RuntimeError(f"Gagal mengambil data Open-Meteo setelah {max_retries} percobaan: {last_err}")


def archive_raw_weather(payload: dict) -> str:
    """Menyimpan respons JSON mentah ke MinIO (Bronze Layer)."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )
    now = datetime.now(timezone.utc)
    city_slug = WEATHER_CITY.lower().replace(" ", "_")
    key = f"dt={now.strftime('%Y-%m-%d')}/weather_{city_slug}_{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    s3.put_object(
        Bucket=MINIO_BUCKET,
        Key=key,
        Body=json.dumps(payload, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    log.info("Raw weather disimpan ke s3://%s/%s", MINIO_BUCKET, key)
    return key


def transform_and_validate(payload: dict) -> list[tuple]:
    """Mengubah array hourly Open-Meteo menjadi baris tervalidasi untuk PostgreSQL."""
    hourly = payload["hourly"]
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    hums = hourly.get("relative_humidity_2m", [])
    winds = hourly.get("wind_speed_10m", [])
    codes = hourly.get("weather_code", [])

    now_utc = datetime.now(timezone.utc)
    valid_rows = []
    skipped = 0

    for t_str, temp, hum, wind, code in zip(times, temps, hums, winds, codes):
        if t_str is None or temp is None:
            skipped += 1
            continue
        if not (-30.0 <= float(temp) <= 60.0):
            skipped += 1
            continue
        if hum is not None and not (0.0 <= float(hum) <= 100.0):
            skipped += 1
            continue

        # Open-Meteo UTC format: "2026-12-06T09:00"
        weather_dt = datetime.fromisoformat(t_str).replace(tzinfo=timezone.utc)
        valid_rows.append((
            weather_dt,
            WEATHER_CITY,
            round(float(temp), 2),
            round(float(hum), 2) if hum is not None else None,
            round(float(wind), 2) if wind is not None else None,
            int(code) if code is not None else None,
            now_utc,
        ))

    log.info("Transformasi cuaca selesai: %d baris valid, %d dilewati", len(valid_rows), skipped)
    return valid_rows


def load_to_postgres(rows: list[tuple]) -> int:
    """UPSERT baris cuaca per jam ke tabel `weather_hourly`."""
    if not rows:
        return 0

    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
        connect_timeout=10,
    )
    try:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO weather_hourly (
                    weather_time, city, outdoor_temp_c, outdoor_humidity_pct,
                    wind_speed_kmh, weather_code, fetched_at
                ) VALUES %s
                ON CONFLICT (weather_time) DO UPDATE SET
                    city                 = EXCLUDED.city,
                    outdoor_temp_c       = EXCLUDED.outdoor_temp_c,
                    outdoor_humidity_pct = EXCLUDED.outdoor_humidity_pct,
                    wind_speed_kmh       = EXCLUDED.wind_speed_kmh,
                    weather_code         = EXCLUDED.weather_code,
                    fetched_at           = EXCLUDED.fetched_at
                """,
                rows,
            )
        conn.commit()
        log.info("Berhasil upsert %d baris ke tabel weather_hourly.", len(rows))
        return len(rows)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    t0 = time.time()
    payload = fetch_open_meteo()
    archive_raw_weather(payload)
    rows = transform_and_validate(payload)
    loaded = load_to_postgres(rows)
    log.info("Weather batch job selesai dalam %.2fs (%d baris).", time.time() - t0, loaded)


if __name__ == "__main__":
    main()
