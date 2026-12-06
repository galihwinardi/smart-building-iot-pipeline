"""
DAG Utama: smartbuilding_batch_pipeline
=======================================
Orkestrasi batch pipeline Smart Building IoT secara otomatis setiap jam:

    check_infrastructure
       ├──► ingest_weather_open_meteo   (Open-Meteo REST API -> MinIO & Postgres)
       └──► check_raw_sensor_files      (Cek arsip raw sensor di MinIO untuk tanggal target)
                  │
                  ▼
       run_spark_daily_summary          (Spark Batch: MinIO raw + cuaca -> daily_room_summary)
                  │
                  ▼
       validate_batch_output            (Audit hasil akhir & skor Data Quality >= 80%)
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import boto3
import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from callbacks import notify_dag_success, notify_task_failure

log = logging.getLogger("airflow.smartbuilding_batch")

default_args = {
    "owner": "smartbuilding-de",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": notify_task_failure,
}


def check_infrastructure():
    """Memastikan MinIO (Data Lake) dan PostgreSQL (Data Warehouse) siap diakses."""
    # 1. Cek PostgreSQL
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartbuilding"),
        user=os.getenv("DB_PIPELINE_USER", "pipeline_writer"),
        password=os.getenv("DB_PIPELINE_PASSWORD", ""),
        connect_timeout=10,
    )
    with conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dim_sensors")
        sensor_count = cur.fetchone()[0]
    if sensor_count == 0:
        raise ValueError("Tabel dim_sensors kosong!")
    log.info("PostgreSQL OK: %d sensor terdaftar di dim_sensors.", sensor_count)

    # 2. Cek MinIO buckets
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD"),
        region_name="us-east-1",
    )
    for bucket in [
        os.getenv("MINIO_BUCKET_RAW_SENSOR", "raw-sensor"),
        os.getenv("MINIO_BUCKET_RAW_WEATHER", "raw-weather"),
    ]:
        s3.head_bucket(Bucket=bucket)
        log.info("MinIO bucket OK: s3://%s", bucket)


def check_raw_sensor_files(target_date: str):
    """Memastikan tersedia file data mentah sensor di MinIO untuk tanggal target."""
    bucket = os.getenv("MINIO_BUCKET_RAW_SENSOR", "raw-sensor")
    prefix = f"dt={target_date}/"
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD"),
        region_name="us-east-1",
    )
    paginator = s3.get_paginator("list_objects_v2")
    file_count = 0
    total_bytes = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".jsonl"):
                file_count += 1
                total_bytes += obj["Size"]

    if file_count == 0:
        raise FileNotFoundError(
            f"Tidak ditemukan file raw sensor di s3://{bucket}/{prefix}. "
            "Pastikan simulator dan raw-archiver aktif."
        )
    log.info(
        "Ditemukan %d file raw sensor (%.2f MB) pada s3://%s/%s",
        file_count, total_bytes / (1024 * 1024), bucket, prefix,
    )
    return {"file_count": file_count, "total_bytes": total_bytes}


def validate_batch_output(target_date: str):
    """Memvalidasi hasil akhir Spark Batch di daily_room_summary & skor Data Quality."""
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartbuilding"),
        user=os.getenv("DB_PIPELINE_USER", "pipeline_writer"),
        password=os.getenv("DB_PIPELINE_PASSWORD", ""),
        connect_timeout=10,
    )
    with conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*), ROUND(SUM(estimated_energy_kwh)::numeric, 2),
                   ROUND(AVG(avg_temp_c)::numeric, 2)
            FROM daily_room_summary
            WHERE summary_date = %s::date
            """,
            (target_date,),
        )
        rooms, total_kwh, avg_temp = cur.fetchone()

        cur.execute(
            """
            SELECT total_records, valid_records, quality_score_pct
            FROM data_quality_metrics
            WHERE pipeline_stage = 'batch'
            ORDER BY measured_at DESC
            LIMIT 1
            """
        )
        dq = cur.fetchone()

    if not rooms or rooms < 1:
        raise ValueError(f"daily_room_summary untuk {target_date} kosong!")
    if not dq or float(dq[2]) < 80.0:
        raise ValueError(f"Skor kualitas data batch terlalu rendah: {dq}")

    log.info(
        "Validasi batch [%s] LULUS | ruangan=%d | total_energi=%s kWh | "
        "avg_suhu=%s C | DQ=%s%% (%s/%s)",
        target_date, rooms, total_kwh, avg_temp, dq[2], dq[1], dq[0],
    )


with DAG(
    dag_id="smartbuilding_batch_pipeline",
    description="Orkestrasi batch pipeline Smart Building (Open-Meteo + Spark Batch MinIO -> PostgreSQL)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 * * * *",  # berjalan otomatis setiap jam
    catchup=False,
    max_active_runs=1,
    tags=["smartbuilding", "batch", "spark", "production"],
    on_success_callback=notify_dag_success,
) as dag:
    t_check_infra = PythonOperator(
        task_id="check_infrastructure",
        python_callable=check_infrastructure,
    )

    t_ingest_weather = BashOperator(
        task_id="ingest_weather_open_meteo",
        bash_command="python3 /opt/spark/jobs/fetch_weather_batch.py",
    )

    t_check_raw = PythonOperator(
        task_id="check_raw_sensor_files",
        python_callable=check_raw_sensor_files,
        op_kwargs={"target_date": "{{ ds }}"},
    )

    t_spark_batch = BashOperator(
        task_id="run_spark_daily_summary",
        bash_command=(
            '/opt/spark/bin/spark-submit --master "local[2]" --driver-memory 768m '
            '/opt/spark/jobs/batch_daily_summary.py --date "{{ ds }}"'
        ),
    )

    t_validate = PythonOperator(
        task_id="validate_batch_output",
        python_callable=validate_batch_output,
        op_kwargs={"target_date": "{{ ds }}"},
    )

    # Dependensi DAG: cek infra -> (ambil cuaca & cek raw paralel) -> Spark Batch -> validasi
    t_check_infra >> [t_ingest_weather, t_check_raw]
    [t_ingest_weather, t_check_raw] >> t_spark_batch >> t_validate
