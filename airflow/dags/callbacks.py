"""
Callback Notifikasi Airflow — Pencatatan Kegagalan & Keberhasilan Workflow
==========================================================================
Setiap task yang gagal otomatis menjalankan `notify_task_failure`:
  1. Menyimpan notifikasi ke tabel PostgreSQL `pipeline_notifications`
     (sehingga bisa langsung dilihat di Adminer dan dashboard Grafana).
  2. Menulis entri terstruktur ke file `/opt/airflow/logs/failure_notifications.log`.
  3. (Opsional) Mengirim HTTP POST ke webhook (Discord/Slack) jika
     environment variable `FAILURE_WEBHOOK_URL` diisi di `.env`.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

import psycopg2
import requests

log = logging.getLogger("airflow.callbacks")

LOG_FILE = "/opt/airflow/logs/failure_notifications.log"


def _insert_notification(
    dag_id: str,
    task_id: str,
    run_id: str,
    event_type: str,
    severity: str,
    message: str,
):
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "smartbuilding"),
        user=os.getenv("DB_PIPELINE_USER", "pipeline_writer"),
        password=os.getenv("DB_PIPELINE_PASSWORD", ""),
        connect_timeout=10,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO pipeline_notifications (
                    dag_id, task_id, run_id, event_type, severity, message
                ) VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (dag_id, task_id, run_id, event_type, severity, message),
            )
        conn.commit()
    finally:
        conn.close()


def notify_task_failure(context: dict):
    """Dipanggil otomatis oleh Airflow ketika sebuah task gagal setelah seluruh retry habis."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exc = context.get("exception", "Unknown error")
    try_num = ti.try_number if ti else 0

    message = (
        f"[ALERT] Task '{task_id}' pada DAG '{dag_id}' GAGAL "
        f"(run={run_id}, percobaan={try_num}): {exc}"
    )
    log.error(message)

    # 1. Tulis ke file log notifikasi
    try:
        os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": "CRITICAL",
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "try_number": try_num,
            "error": str(exc),
        }
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
    except Exception as file_err:
        log.warning("Gagal menulis file log notifikasi: %s", file_err)

    # 2. Simpan ke PostgreSQL pipeline_notifications
    try:
        _insert_notification(dag_id, task_id, run_id, "TASK_FAILURE", "CRITICAL", message)
    except Exception as db_err:
        log.warning("Gagal menyimpan notifikasi kegagalan ke PostgreSQL: %s", db_err)

    # 3. Opsional: kirim ke Discord / Slack webhook jika dikonfigurasi
    webhook_url = os.getenv("FAILURE_WEBHOOK_URL", "").strip()
    if webhook_url:
        try:
            requests.post(webhook_url, json={"content": message, "text": message}, timeout=10)
            log.info("Notifikasi kegagalan berhasil dikirim ke webhook.")
        except Exception as wh_err:
            log.warning("Gagal mengirim notifikasi webhook: %s", wh_err)


def notify_dag_success(context: dict):
    """Mencatat keberhasilan eksekusi DAG ke tabel `pipeline_notifications`."""
    dag_run = context.get("dag_run")
    dag_id = dag_run.dag_id if dag_run else "unknown_dag"
    run_id = dag_run.run_id if dag_run else "unknown_run"
    message = f"[OK] DAG '{dag_id}' selesai sukses (run={run_id})."
    log.info(message)
    try:
        _insert_notification(dag_id, "__dag__", run_id, "DAG_SUCCESS", "INFO", message)
    except Exception as db_err:
        log.warning("Gagal mencatat keberhasilan DAG ke PostgreSQL: %s", db_err)
