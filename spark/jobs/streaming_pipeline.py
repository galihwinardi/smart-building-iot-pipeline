"""
Spark Structured Streaming — ETL, Data Quality, Windowing & Real-Time Alerts
============================================================================
Membaca stream JSON dari Kafka topic `sensor.raw` dan menjalankan 2 query
streaming secara paralel dalam satu SparkSession:

1. Query ETL & Data Quality (`etl_dq_query`, trigger tiap 15 detik):
   - Validasi setiap pesan terhadap kontrak skema Data Quality:
       * MISSING_VALUE  : field wajib bernilai null / kosong
       * BAD_FORMAT     : angka koma ("24,5") atau timestamp bukan ISO-8601 UTC
       * INVALID_RANGE  : nilai di luar batas fisik wajar (mis. suhu 999 C, RH 150%)
       * UNKNOWN_SENSOR : sensor_id tidak terdaftar di tabel dim_sensors
       * DUPLICATE      : event_id ganda (dalam micro-batch maupun lintas micro-batch)
   - Data valid     -> `sensor_readings_clean` (PostgreSQL, Silver Layer)
   - Data ditolak   -> `sensor_quarantine` (PostgreSQL, audit sebelum vs sesudah)
   - Metrik batch   -> `data_quality_metrics` (PostgreSQL) & Prometheus (:8000)
   - Deteksi alert  -> `sensor_alerts` (dengan cooldown 60 detik per sensor)

2. Query Windowing 1 Menit (`window_1m_query`, trigger tiap 30 detik):
   - Menggunakan event-time tumbling window 1 menit + watermark 2 menit
   - Menghitung avg/min/max suhu, avg kelembapan, avg/max CO2, avg listrik per sensor
   - Hasil di-upsert ke `sensor_window_1m` (PostgreSQL, Gold Layer)
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# ---------------------------------------------------------------------------
# Konfigurasi dari environment variable
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "smartbuilding")
PG_USER = os.getenv("DB_PIPELINE_USER", "pipeline_writer")
PG_PASS = os.getenv("DB_PIPELINE_PASSWORD", "")

CHECKPOINT_ROOT = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark/checkpoints")
METRICS_PORT = int(os.getenv("SPARK_METRICS_PORT", "8000"))
ALERT_COOLDOWN_SEC = int(os.getenv("ALERT_COOLDOWN_SECONDS", "60"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | spark-streaming | %(message)s",
)
log = logging.getLogger("spark-streaming")

# ---------------------------------------------------------------------------
# Metrik Prometheus (digunakan juga pada Tahap 7: Monitoring)
# ---------------------------------------------------------------------------
METRIC_RECORDS = Counter(
    "pipeline_streaming_records_total",
    "Jumlah pesan sensor yang diproses oleh Spark Streaming per status validasi",
    ["status"],
)
METRIC_ALERTS = Counter(
    "pipeline_streaming_alerts_total",
    "Jumlah peringatan real-time yang dihasilkan",
    ["alert_type", "severity"],
)
METRIC_BATCH_LATENCY = Gauge(
    "pipeline_streaming_batch_latency_seconds",
    "Durasi pemrosesan micro-batch terakhir (detik)",
    ["query"],
)
METRIC_QUALITY_SCORE = Gauge(
    "pipeline_streaming_quality_score_pct",
    "Persentase data valid pada micro-batch terakhir (%)",
)
METRIC_BATCH_ERRORS = Counter(
    "pipeline_streaming_batch_errors_total",
    "Jumlah kegagalan eksekusi micro-batch",
    ["query"],
)

# Semua kolom JSON dibaca sebagai STRING dulu agar angka koma ("24,5")
# atau timestamp non-ISO tidak diam-diam berubah jadi NULL sebelum divalidasi.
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

# Cache cooldown alert di memori: {(sensor_id, alert_type): last_epoch_sec}
alert_last_sent: dict[tuple[str, str], float] = {}


def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
        connect_timeout=10,
    )


def load_sensor_dimensions() -> dict[str, dict]:
    """Memuat metadata & ambang batas 20 sensor dari tabel dim_sensors."""
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT sensor_id, room_id, floor, room_type,
                   temp_min_c, temp_max_c, co2_threshold_ppm, power_max_watt
            FROM dim_sensors
            """
        )
        rows = cur.fetchall()
    dims = {}
    for r in rows:
        dims[r[0]] = {
            "room_id": r[1],
            "floor": r[2],
            "room_type": r[3],
            "temp_min_c": r[4],
            "temp_max_c": r[5],
            "co2_threshold_ppm": r[6],
            "power_max_watt": r[7],
        }
    log.info("Memuat %d definisi sensor dari dim_sensors.", len(dims))
    return dims


def apply_validation_columns(df, valid_sensor_ids: list[str]):
    """Mem-parsing JSON mentah dan mengklasifikasikan status kualitas data."""
    parsed = (
        df.selectExpr("CAST(value AS STRING) AS raw_payload")
        .withColumn("j", F.from_json(F.col("raw_payload"), RAW_SCHEMA))
        .select(
            "raw_payload",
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
        .withColumn(
            "temperature_c",
            F.when(~is_missing & ~is_bad_format, F.col("temp_str").cast("double")),
        )
        .withColumn(
            "humidity_pct",
            F.when(~is_missing & ~is_bad_format, F.col("hum_str").cast("double")),
        )
        .withColumn(
            "co2_ppm",
            F.when(~is_missing & ~is_bad_format, F.col("co2_str").cast("double")),
        )
        .withColumn(
            "power_watt",
            F.when(~is_missing & ~is_bad_format, F.col("power_str").cast("double")),
        )
        .withColumn(
            "event_time",
            F.when(
                ~is_missing & ~is_bad_format,
                F.to_timestamp(F.col("event_time_str")),
            ),
        )
    )

    is_invalid_range = (
        (F.col("temperature_c") < -10.0) | (F.col("temperature_c") > 60.0)
        | (F.col("humidity_pct") < 0.0) | (F.col("humidity_pct") > 100.0)
        | (F.col("co2_ppm") < 300.0) | (F.col("co2_ppm") > 10000.0)
        | (F.col("power_watt") < 0.0) | (F.col("power_watt") > 50000.0)
    )

    is_unknown_sensor = ~F.col("sensor_id_str").isin(valid_sensor_ids)

    return casted.withColumn(
        "dq_status",
        F.when(F.col("is_missing"), F.lit("MISSING_VALUE"))
        .when(F.col("is_bad_format") | F.col("event_time").isNull(), F.lit("BAD_FORMAT"))
        .when(is_unknown_sensor, F.lit("UNKNOWN_SENSOR"))
        .when(is_invalid_range, F.lit("INVALID_RANGE"))
        .otherwise(F.lit("VALID")),
    )


def evaluate_alerts(clean_rows: list[tuple], sensor_dims: dict[str, dict]) -> list[tuple]:
    """Memeriksa ambang batas suhu/CO2/listrik dengan cooldown 60 detik per sensor."""
    now_epoch = time.time()
    alerts = []

    for event_id, sensor_id, event_time, temp, hum, co2, power in clean_rows:
        dim = sensor_dims.get(sensor_id)
        if not dim:
            continue

        candidates = []
        if temp >= dim["temp_max_c"]:
            candidates.append((
                "HIGH_TEMPERATURE", "CRITICAL", temp, dim["temp_max_c"],
                f"Ruang {dim['room_id']} ({dim['room_type']}): suhu kritis {temp:.2f} C (batas {dim['temp_max_c']} C)",
            ))
        elif temp >= dim["temp_max_c"] - 1.5:
            candidates.append((
                "HIGH_TEMPERATURE", "WARNING", temp, dim["temp_max_c"] - 1.5,
                f"Ruang {dim['room_id']} ({dim['room_type']}): suhu mendekati batas {temp:.2f} C",
            ))
        elif temp <= dim["temp_min_c"]:
            candidates.append((
                "LOW_TEMPERATURE", "WARNING", temp, dim["temp_min_c"],
                f"Ruang {dim['room_id']} ({dim['room_type']}): suhu terlalu rendah {temp:.2f} C (min {dim['temp_min_c']} C)",
            ))

        if co2 >= dim["co2_threshold_ppm"]:
            candidates.append((
                "HIGH_CO2", "CRITICAL", co2, dim["co2_threshold_ppm"],
                f"Ruang {dim['room_id']}: CO2 tinggi {co2:.1f} ppm (batas {dim['co2_threshold_ppm']} ppm)",
            ))
        elif co2 >= dim["co2_threshold_ppm"] * 0.85:
            candidates.append((
                "HIGH_CO2", "WARNING", co2, dim["co2_threshold_ppm"] * 0.85,
                f"Ruang {dim['room_id']}: CO2 meningkat {co2:.1f} ppm",
            ))

        if power >= dim["power_max_watt"]:
            candidates.append((
                "HIGH_POWER", "CRITICAL", power, dim["power_max_watt"],
                f"Ruang {dim['room_id']}: daya listrik melebihi batas {power:.1f} W",
            ))

        for alert_type, severity, value, threshold, msg in candidates:
            key = (sensor_id, alert_type)
            if now_epoch - alert_last_sent.get(key, 0.0) >= ALERT_COOLDOWN_SEC:
                alert_last_sent[key] = now_epoch
                alerts.append((
                    event_id, sensor_id, event_time, alert_type,
                    severity, value, threshold, msg,
                ))

    return alerts


def make_etl_batch_handler(sensor_dims: dict[str, dict]):
    valid_sensor_ids = list(sensor_dims.keys())

    def process_etl_batch(batch_df, batch_id: int):
        t0 = time.time()
        try:
            validated = apply_validation_columns(batch_df, valid_sensor_ids)

            # Deteksi duplikat dalam satu micro-batch
            w_dup = Window.partitionBy("event_id_str").orderBy(F.monotonically_increasing_id())
            classified = validated.withColumn(
                "dq_status",
                F.when(
                    (F.col("dq_status") == "VALID") & (F.row_number().over(w_dup) > 1),
                    F.lit("DUPLICATE"),
                ).otherwise(F.col("dq_status")),
            )

            rows = classified.select(
                "dq_status",
                "event_id_str",
                "sensor_id_str",
                "event_time",
                "temperature_c",
                "humidity_pct",
                "co2_ppm",
                "power_watt",
                "raw_payload",
            ).collect()

            if not rows:
                return

            clean_candidates = []
            clean_payload_map = {}
            quarantine_rows = []
            counts = {
                "MISSING_VALUE": 0,
                "BAD_FORMAT": 0,
                "INVALID_RANGE": 0,
                "UNKNOWN_SENSOR": 0,
                "DUPLICATE": 0,
            }

            for r in rows:
                status = r["dq_status"]
                if status == "VALID":
                    clean_candidates.append((
                        r["event_id_str"],
                        r["sensor_id_str"],
                        r["event_time"],
                        r["temperature_c"],
                        r["humidity_pct"],
                        r["co2_ppm"],
                        r["power_watt"],
                    ))
                    clean_payload_map[r["event_id_str"]] = (r["sensor_id_str"], r["raw_payload"])
                else:
                    counts[status] = counts.get(status, 0) + 1
                    quarantine_rows.append((
                        r["event_id_str"],
                        r["sensor_id_str"],
                        r["raw_payload"],
                        status,
                    ))

            inserted_clean_rows = []
            alerts = []

            with get_pg_conn() as conn, conn.cursor() as cur:
                # 1. Simpan data valid (ON CONFLICT menangkap duplikat lintas micro-batch)
                if clean_candidates:
                    inserted_ids = execute_values(
                        cur,
                        """
                        INSERT INTO sensor_readings_clean (
                            event_id, sensor_id, event_time,
                            temperature_c, humidity_pct, co2_ppm, power_watt
                        ) VALUES %s
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id::text
                        """,
                        clean_candidates,
                        fetch=True,
                    )
                    inserted_set = {row[0] for row in inserted_ids}

                    for item in clean_candidates:
                        eid = item[0]
                        if eid in inserted_set:
                            inserted_clean_rows.append(item)
                        else:
                            counts["DUPLICATE"] += 1
                            sid, raw_p = clean_payload_map[eid]
                            quarantine_rows.append((eid, sid, raw_p, "DUPLICATE"))

                # 2. Simpan data kotor ke sensor_quarantine
                if quarantine_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO sensor_quarantine (
                            event_id, sensor_id, raw_payload, rejection_reason
                        ) VALUES %s
                        """,
                        quarantine_rows,
                    )

                # 3. Evaluasi & simpan alert real-time
                if inserted_clean_rows:
                    alerts = evaluate_alerts(inserted_clean_rows, sensor_dims)
                    if alerts:
                        execute_values(
                            cur,
                            """
                            INSERT INTO sensor_alerts (
                                event_id, sensor_id, alert_time, alert_type,
                                severity, metric_value, threshold_value, message
                            ) VALUES %s
                            ON CONFLICT (event_id, alert_type) DO NOTHING
                            """,
                            alerts,
                        )

                # 4. Catat metrik kualitas data micro-batch ini
                total_records = len(rows)
                valid_count = len(inserted_clean_rows)
                quarantined_count = len(quarantine_rows)
                quality_pct = round((valid_count / total_records) * 100.0, 2) if total_records else 100.0

                cur.execute(
                    """
                    INSERT INTO data_quality_metrics (
                        pipeline_stage, total_records, valid_records, quarantined_records,
                        missing_count, invalid_count, bad_format_count, duplicate_count,
                        quality_score_pct
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        "streaming",
                        total_records,
                        valid_count,
                        quarantined_count,
                        counts["MISSING_VALUE"],
                        counts["INVALID_RANGE"],
                        counts["BAD_FORMAT"],
                        counts["DUPLICATE"],
                        quality_pct,
                    ),
                )

            duration = time.time() - t0
            METRIC_BATCH_LATENCY.labels(query="etl").set(duration)
            METRIC_QUALITY_SCORE.set(quality_pct)
            METRIC_RECORDS.labels(status="valid").inc(valid_count)
            for k, v in counts.items():
                if v > 0:
                    METRIC_RECORDS.labels(status=k.lower()).inc(v)
            for a in alerts:
                METRIC_ALERTS.labels(alert_type=a[3], severity=a[4]).inc()

            log.info(
                "ETL batch #%d (%.2fs) | total=%d valid=%d (%.1f%%) "
                "quarantine=%d [miss=%d inv=%d fmt=%d dup=%d] alerts=%d",
                batch_id, duration, total_records, valid_count, quality_pct,
                quarantined_count, counts["MISSING_VALUE"], counts["INVALID_RANGE"],
                counts["BAD_FORMAT"], counts["DUPLICATE"], len(alerts),
            )
        except Exception as exc:
            METRIC_BATCH_ERRORS.labels(query="etl").inc()
            log.exception("Gagal memproses ETL batch #%d: %s", batch_id, exc)
            raise

    return process_etl_batch


def process_window_batch(batch_df, batch_id: int):
    """Menyimpan hasil agregasi tumbling window 1 menit ke PostgreSQL (UPSERT)."""
    t0 = time.time()
    try:
        rows = batch_df.collect()
        if not rows:
            return

        now_utc = datetime.now(timezone.utc)
        values = [
            (
                r["window_start"],
                r["window_end"],
                r["sensor_id"],
                r["avg_temp_c"],
                r["min_temp_c"],
                r["max_temp_c"],
                r["avg_humidity_pct"],
                r["avg_co2_ppm"],
                r["max_co2_ppm"],
                r["avg_power_watt"],
                r["record_count"],
                now_utc,
            )
            for r in rows
        ]

        with get_pg_conn() as conn, conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO sensor_window_1m (
                    window_start, window_end, sensor_id,
                    avg_temp_c, min_temp_c, max_temp_c,
                    avg_humidity_pct, avg_co2_ppm, max_co2_ppm,
                    avg_power_watt, record_count, updated_at
                ) VALUES %s
                ON CONFLICT (window_start, sensor_id) DO UPDATE SET
                    avg_temp_c       = EXCLUDED.avg_temp_c,
                    min_temp_c       = EXCLUDED.min_temp_c,
                    max_temp_c       = EXCLUDED.max_temp_c,
                    avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                    avg_co2_ppm      = EXCLUDED.avg_co2_ppm,
                    max_co2_ppm      = EXCLUDED.max_co2_ppm,
                    avg_power_watt   = EXCLUDED.avg_power_watt,
                    record_count     = EXCLUDED.record_count,
                    updated_at       = EXCLUDED.updated_at
                """,
                values,
            )

        duration = time.time() - t0
        METRIC_BATCH_LATENCY.labels(query="window").set(duration)
        log.info(
            "Window 1m batch #%d (%.2fs) | %d baris agregasi di-upsert",
            batch_id, duration, len(values),
        )
    except Exception as exc:
        METRIC_BATCH_ERRORS.labels(query="window").inc()
        log.exception("Gagal memproses Window batch #%d: %s", batch_id, exc)
        raise


def main():
    start_http_server(METRICS_PORT)
    log.info("Prometheus metrics aktif di :%d/metrics", METRICS_PORT)

    sensor_dims = load_sensor_dimensions()
    valid_sensor_ids = list(sensor_dims.keys())

    spark = (
        SparkSession.builder
        .appName("SmartBuilding-SparkStreaming")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Query 1: ETL, Data Quality Validation, Quarantine & Real-time Alerts
    raw_stream_etl = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load()
    )

    raw_stream_etl.writeStream \
        .queryName("etl_dq_query") \
        .trigger(processingTime="15 seconds") \
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/etl_dq") \
        .foreachBatch(make_etl_batch_handler(sensor_dims)) \
        .start()

    # Query 2: Tumbling Window 1 Menit + Watermark 2 Menit
    raw_stream_win = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load()
    )

    clean_for_window = (
        apply_validation_columns(raw_stream_win, valid_sensor_ids)
        .filter(F.col("dq_status") == "VALID")
        .select(
            F.col("event_id_str").alias("event_id"),
            F.col("sensor_id_str").alias("sensor_id"),
            "event_time",
            "temperature_c",
            "humidity_pct",
            "co2_ppm",
            "power_watt",
        )
        .withWatermark("event_time", "2 minutes")
        .dropDuplicates(["event_id", "event_time"])
    )

    windowed_agg = (
        clean_for_window
        .groupBy(
            F.window(F.col("event_time"), "1 minute").alias("w"),
            F.col("sensor_id"),
        )
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
            F.round(F.min("temperature_c"), 2).alias("min_temp_c"),
            F.round(F.max("temperature_c"), 2).alias("max_temp_c"),
            F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
            F.round(F.avg("co2_ppm"), 1).alias("avg_co2_ppm"),
            F.round(F.max("co2_ppm"), 1).alias("max_co2_ppm"),
            F.round(F.avg("power_watt"), 1).alias("avg_power_watt"),
            F.count("*").alias("record_count"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "sensor_id",
            "avg_temp_c",
            "min_temp_c",
            "max_temp_c",
            "avg_humidity_pct",
            "avg_co2_ppm",
            "max_co2_ppm",
            "avg_power_watt",
            "record_count",
        )
    )

    windowed_agg.writeStream \
        .queryName("window_1m_query") \
        .outputMode("update") \
        .trigger(processingTime="30 seconds") \
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/window_1m") \
        .foreachBatch(process_window_batch) \
        .start()

    log.info("Spark Structured Streaming aktif (Spark UI: :4040, Metrics: :%d)", METRICS_PORT)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
