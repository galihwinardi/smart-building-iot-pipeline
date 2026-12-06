"""
Spark Batch Processing — Rekap Harian Sensor + Cuaca Luar (MinIO -> PostgreSQL)
===============================================================================
Membaca seluruh data mentah JSON Lines dari Data Lake MinIO (Bronze Layer):
    s3a://raw-sensor/dt=YYYY-MM-DD/hr=*/*.jsonl

Proses Batch ETL:
  1. Extract   : Baca seluruh file raw .jsonl untuk tanggal target dari MinIO via S3A.
  2. Clean & DQ: Validasi kontrak skema (MISSING_VALUE, BAD_FORMAT, INVALID_RANGE,
                 UNKNOWN_SENSOR, DUPLICATE) dan hitung perbandingan sebelum vs sesudah.
  3. Aggregate : Hitung statistik harian per ruangan (avg/min/max suhu, kelembapan,
                 CO2, daya rata-rata, dan estimasi konsumsi energi kWh).
  4. Enrich    : Gabungkan dengan rata-rata suhu luar ruangan dari `weather_hourly`
                 (Open-Meteo API) untuk menghitung selisih suhu indoor vs outdoor.
  5. Load      : UPSERT ke tabel `daily_room_summary` dan catat skor kualitas ke
                 `data_quality_metrics` (pipeline_stage = 'batch').

Perbedaan dengan Spark Streaming:
  - Streaming memproses data secara kontinu (window 1 menit & alert real-time).
  - Batch memproses keseluruhan data mentah historis/harian dari Data Lake dan
    menggabungkannya dengan sumber eksternal (cuaca) untuk analitik menyeluruh.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# ---------------------------------------------------------------------------
# Konfigurasi dari environment variable
# ---------------------------------------------------------------------------
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_RAW_SENSOR", "raw-sensor")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "smartbuilding")
PG_USER = os.getenv("DB_PIPELINE_USER", "pipeline_writer")
PG_PASS = os.getenv("DB_PIPELINE_PASSWORD", "")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | spark-batch | %(message)s",
)
log = logging.getLogger("spark-batch")

RAW_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("room_id", StringType(), True),
    StructField("floor", StringType(), True),
    StructField("room_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("temperature_c", StringType(), True),
    StructField("humidity_pct", StringType(), True),
    StructField("co2_ppm", StringType(), True),
    StructField("power_watt", StringType(), True),
])

UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
ISO_UTC_REGEX = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"
NUMBER_REGEX = r"^-?\d+(\.\d+)?$"


def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
        connect_timeout=10,
    )


def fetch_valid_sensor_ids() -> list[str]:
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT sensor_id FROM dim_sensors")
        return [r[0] for r in cur.fetchall()]


def fetch_avg_outdoor_temp(target_date: str) -> float | None:
    """Mengambil rata-rata suhu luar ruangan pada tanggal target dari weather_hourly."""
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT ROUND(AVG(outdoor_temp_c)::numeric, 2)
            FROM weather_hourly
            WHERE weather_time::date = %s::date
            """,
            (target_date,),
        )
        row = cur.fetchone()
        return float(row[0]) if row and row[0] is not None else None


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("SmartBuilding-SparkBatchDailySummary")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_batch(target_date: str):
    t0 = time.time()
    s3_path = f"s3a://{MINIO_BUCKET}/dt={target_date}/hr=*/*.jsonl"
    log.info("Memulai Spark Batch untuk tanggal %s dari %s", target_date, s3_path)

    valid_sensor_ids = fetch_valid_sensor_ids()
    avg_outdoor_temp = fetch_avg_outdoor_temp(target_date)
    log.info(
        "Metadata siap: %d sensor valid | rata-rata suhu luar (%s) = %s C",
        len(valid_sensor_ids),
        target_date,
        f"{avg_outdoor_temp:.2f}" if avg_outdoor_temp is not None else "N/A",
    )

    spark = build_spark()
    try:
        raw_df = spark.read.text(s3_path).withColumnRenamed("value", "raw_payload")

        parsed = (
            raw_df.withColumn("j", F.from_json(F.col("raw_payload"), RAW_SCHEMA))
            .select(
                F.col("j.event_id").alias("event_id_str"),
                F.col("j.sensor_id").alias("sensor_id_str"),
                F.col("j.event_time").alias("event_time_str"),
                F.col("j.temperature_c").alias("temp_str"),
                F.col("j.humidity_pct").alias("hum_str"),
                F.col("j.co2_ppm").alias("co2_str"),
                F.col("j.power_watt").alias("power_str"),
            )
        )

        is_missing = (
            F.col("event_id_str").isNull()
            | F.col("sensor_id_str").isNull()
            | F.col("event_time_str").isNull()
            | F.col("temp_str").isNull()
            | F.col("hum_str").isNull()
            | F.col("co2_str").isNull()
            | F.col("power_str").isNull()
        )

        is_bad_format = (
            ~F.col("event_id_str").rlike(UUID_REGEX)
            | ~F.col("event_time_str").rlike(ISO_UTC_REGEX)
            | ~F.col("temp_str").rlike(NUMBER_REGEX)
            | ~F.col("hum_str").rlike(NUMBER_REGEX)
            | ~F.col("co2_str").rlike(NUMBER_REGEX)
            | ~F.col("power_str").rlike(NUMBER_REGEX)
        )

        casted = (
            parsed.withColumn("is_missing", is_missing)
            .withColumn("is_bad_format", (~is_missing) & is_bad_format)
            .withColumn("temperature_c", F.when(~is_missing & ~is_bad_format, F.col("temp_str").cast("double")))
            .withColumn("humidity_pct", F.when(~is_missing & ~is_bad_format, F.col("hum_str").cast("double")))
            .withColumn("co2_ppm", F.when(~is_missing & ~is_bad_format, F.col("co2_str").cast("double")))
            .withColumn("power_watt", F.when(~is_missing & ~is_bad_format, F.col("power_str").cast("double")))
            .withColumn("event_time", F.when(~is_missing & ~is_bad_format, F.to_timestamp("event_time_str")))
        )

        is_invalid_range = (
            (F.col("temperature_c") < -10.0) | (F.col("temperature_c") > 60.0)
            | (F.col("humidity_pct") < 0.0) | (F.col("humidity_pct") > 100.0)
            | (F.col("co2_ppm") < 300.0) | (F.col("co2_ppm") > 10000.0)
            | (F.col("power_watt") < 0.0) | (F.col("power_watt") > 50000.0)
        )

        is_unknown_sensor = ~F.col("sensor_id_str").isin(valid_sensor_ids)

        validated = casted.withColumn(
            "dq_status",
            F.when(F.col("is_missing"), F.lit("MISSING_VALUE"))
            .when(F.col("is_bad_format") | F.col("event_time").isNull(), F.lit("BAD_FORMAT"))
            .when(is_unknown_sensor, F.lit("UNKNOWN_SENSOR"))
            .when(is_invalid_range, F.lit("INVALID_RANGE"))
            .otherwise(F.lit("VALID")),
        )

        # Deteksi duplikat penuh lintas seluruh file harian
        w_dup = Window.partitionBy("event_id_str").orderBy(F.monotonically_increasing_id())
        classified = validated.withColumn(
            "dq_status",
            F.when(
                (F.col("dq_status") == "VALID") & (F.row_number().over(w_dup) > 1),
                F.lit("DUPLICATE"),
            ).otherwise(F.col("dq_status")),
        ).cache()

        # Statistik Data Quality (sebelum vs sesudah cleaning batch)
        dq_rows = classified.groupBy("dq_status").count().collect()
        dq_counts = {r["dq_status"]: int(r["count"]) for r in dq_rows}
        total_raw = sum(dq_counts.values())
        valid_count = dq_counts.get("VALID", 0)
        quar_count = total_raw - valid_count
        quality_pct = round((valid_count / total_raw) * 100.0, 2) if total_raw else 100.0

        log.info(
            "Ringkasan Batch DQ [%s] | Raw=%d -> Bersih=%d (%.2f%%) | "
            "Dibuang=%d [missing=%d, invalid=%d, bad_format=%d, duplicate=%d]",
            target_date, total_raw, valid_count, quality_pct, quar_count,
            dq_counts.get("MISSING_VALUE", 0),
            dq_counts.get("INVALID_RANGE", 0),
            dq_counts.get("BAD_FORMAT", 0),
            dq_counts.get("DUPLICATE", 0),
        )

        # Agregasi Harian per Sensor
        clean_df = classified.filter(F.col("dq_status") == "VALID")

        agg_df = (
            clean_df.groupBy(F.col("sensor_id_str").alias("sensor_id"))
            .agg(
                F.count("*").alias("total_readings"),
                F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
                F.round(F.min("temperature_c"), 2).alias("min_temp_c"),
                F.round(F.max("temperature_c"), 2).alias("max_temp_c"),
                F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
                F.round(F.avg("co2_ppm"), 1).alias("avg_co2_ppm"),
                F.round(F.max("co2_ppm"), 1).alias("max_co2_ppm"),
                F.round(F.avg("power_watt"), 1).alias("avg_power_watt"),
                (
                    (F.unix_timestamp(F.max("event_time")) - F.unix_timestamp(F.min("event_time")))
                    / F.lit(3600.0)
                ).alias("observed_hours"),
            )
        )

        summary_rows = agg_df.collect()
        now_utc = datetime.now(timezone.utc)

        db_rows = []
        for r in summary_rows:
            obs_hours = max(float(r["observed_hours"] or 0.0), 1.0 / 60.0)
            energy_kwh = round((float(r["avg_power_watt"]) * obs_hours) / 1000.0, 4)
            temp_diff = (
                round(float(r["avg_temp_c"]) - avg_outdoor_temp, 2)
                if avg_outdoor_temp is not None
                else None
            )
            db_rows.append((
                target_date,
                r["sensor_id"],
                int(r["total_readings"]),
                float(r["avg_temp_c"]),
                float(r["min_temp_c"]),
                float(r["max_temp_c"]),
                float(r["avg_humidity_pct"]),
                float(r["avg_co2_ppm"]),
                float(r["max_co2_ppm"]),
                float(r["avg_power_watt"]),
                energy_kwh,
                avg_outdoor_temp,
                temp_diff,
                now_utc,
            ))

        with get_pg_conn() as conn, conn.cursor() as cur:
            if db_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO daily_room_summary (
                        summary_date, sensor_id, total_readings,
                        avg_temp_c, min_temp_c, max_temp_c,
                        avg_humidity_pct, avg_co2_ppm, max_co2_ppm,
                        avg_power_watt, estimated_energy_kwh,
                        avg_outdoor_temp_c, temp_diff_indoor_outdoor, updated_at
                    ) VALUES %s
                    ON CONFLICT (summary_date, sensor_id) DO UPDATE SET
                        total_readings           = EXCLUDED.total_readings,
                        avg_temp_c               = EXCLUDED.avg_temp_c,
                        min_temp_c               = EXCLUDED.min_temp_c,
                        max_temp_c               = EXCLUDED.max_temp_c,
                        avg_humidity_pct         = EXCLUDED.avg_humidity_pct,
                        avg_co2_ppm              = EXCLUDED.avg_co2_ppm,
                        max_co2_ppm              = EXCLUDED.max_co2_ppm,
                        avg_power_watt           = EXCLUDED.avg_power_watt,
                        estimated_energy_kwh     = EXCLUDED.estimated_energy_kwh,
                        avg_outdoor_temp_c       = EXCLUDED.avg_outdoor_temp_c,
                        temp_diff_indoor_outdoor = EXCLUDED.temp_diff_indoor_outdoor,
                        updated_at               = EXCLUDED.updated_at
                    """,
                    db_rows,
                )

            cur.execute(
                """
                INSERT INTO data_quality_metrics (
                    pipeline_stage, total_records, valid_records, quarantined_records,
                    missing_count, invalid_count, bad_format_count, duplicate_count,
                    quality_score_pct
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    "batch",
                    total_raw,
                    valid_count,
                    quar_count,
                    dq_counts.get("MISSING_VALUE", 0),
                    dq_counts.get("INVALID_RANGE", 0),
                    dq_counts.get("BAD_FORMAT", 0),
                    dq_counts.get("DUPLICATE", 0),
                    quality_pct,
                ),
            )

        classified.unpersist()
        log.info(
            "Spark Batch selesai dalam %.2fs | %d ruangan di-upsert ke daily_room_summary.",
            time.time() - t0, len(db_rows),
        )
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description="Spark Batch Daily Room Summary")
    parser.add_argument(
        "--date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        help="Tanggal target UTC (YYYY-MM-DD), default hari ini",
    )
    args = parser.parse_args()
    run_batch(args.date)


if __name__ == "__main__":
    main()
