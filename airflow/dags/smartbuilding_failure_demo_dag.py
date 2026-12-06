"""
DAG Demo: smartbuilding_failure_demo
====================================
DAG manual (tidak terjadwal) khusus untuk mendemonstrasikan dan menguji:
  1. Auto-Retry & Recovery (`simulate_transient_failure`):
     Gagal pada percobaan ke-1 (simulasi gangguan sementara), lalu otomatis
     di-retry setelah 10 detik dan BERHASIL pada percobaan ke-2.
  2. Failure Notification (`simulate_permanent_failure`):
     Gagal terus hingga retry habis -> memicu `on_failure_callback` yang
     mencatat alert CRITICAL ke tabel `pipeline_notifications` dan
     `/opt/airflow/logs/failure_notifications.log`.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from callbacks import notify_task_failure

log = logging.getLogger("airflow.failure_demo")


def simulate_transient_failure(**context):
    ti = context["task_instance"]
    if ti.try_number == 1:
        log.warning("Simulasi gangguan jaringan sementara pada percobaan #1...")
        raise ConnectionError("Simulasi timeout koneksi sementara (akan pulih saat retry #2)")
    log.info("Pemulihan berhasil pada percobaan #%d!", ti.try_number)


def simulate_permanent_failure(**context):
    ti = context["task_instance"]
    log.error("Simulasi kegagalan permanen pada percobaan #%d...", ti.try_number)
    raise RuntimeError("Simulasi sumber data tidak tersedia -> memicu notifikasi kegagalan")


with DAG(
    dag_id="smartbuilding_failure_demo",
    description="Demo skenario retry otomatis dan notifikasi kegagalan pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # hanya dijalankan manual saat pengujian / demo
    catchup=False,
    tags=["smartbuilding", "testing", "failure-handling"],
) as dag:
    t_retry_ok = PythonOperator(
        task_id="simulate_transient_failure_then_recover",
        python_callable=simulate_transient_failure,
        retries=2,
        retry_delay=timedelta(seconds=10),
        on_failure_callback=notify_task_failure,
    )

    t_fail_notify = PythonOperator(
        task_id="simulate_permanent_failure_with_alert",
        python_callable=simulate_permanent_failure,
        retries=1,
        retry_delay=timedelta(seconds=10),
        on_failure_callback=notify_task_failure,
    )

    t_retry_ok >> t_fail_notify
