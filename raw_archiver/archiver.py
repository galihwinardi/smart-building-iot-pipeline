"""
Raw Data Archiver — Kafka -> MinIO (Data Lake / Bronze Layer)
=============================================================
Membaca data mentah dari topic Kafka `sensor.raw` apa adanya (termasuk data
kotor: missing, invalid, duplicate, bad_format) lalu menyimpannya ke MinIO
dalam format JSON Lines (.jsonl), dipartisi per tanggal & jam:

    s3://raw-sensor/dt=YYYY-MM-DD/hr=HH/sensor_<timestamp>_<shortid>.jsonl

Kenapa disimpan apa adanya?
  - Sesuai prinsip Data Lake (Bronze Layer): data mentah TIDAK diubah agar
    bisa diaudit, dibandingkan dengan data olahan, dan diproses ulang oleh
    Spark Batch kapan saja.
  - Offset Kafka baru di-commit SETELAH file berhasil tersimpan di MinIO
    (at-least-once delivery), sehingga data tidak hilang jika terjadi gangguan.
"""

import logging
import os
import signal
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import Consumer, KafkaError

# ---------------------------------------------------------------------------
# Konfigurasi (dari environment variable)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
KAFKA_GROUP = os.getenv("RAW_ARCHIVER_GROUP", "raw-archiver-group")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_RAW_SENSOR", "raw-sensor")

FLUSH_MAX_RECORDS = int(os.getenv("ARCHIVER_FLUSH_MAX_RECORDS", "200"))
FLUSH_INTERVAL_SEC = float(os.getenv("ARCHIVER_FLUSH_INTERVAL_SEC", "30"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | raw-archiver | %(message)s",
)
log = logging.getLogger("raw-archiver")

running = True


def handle_stop(signum, frame):
    global running
    log.info("Sinyal berhenti diterima, menyimpan buffer terakhir...")
    running = False


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def upload_batch(s3, records: list[bytes]) -> str:
    """Mengunggah kumpulan baris JSON mentah ke MinIO dengan partisi tanggal/jam."""
    now = datetime.now(timezone.utc)
    key = (
        f"dt={now.strftime('%Y-%m-%d')}/"
        f"hr={now.strftime('%H')}/"
        f"sensor_{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}.jsonl"
    )
    body = b"\n".join(records) + b"\n"
    s3.put_object(
        Bucket=MINIO_BUCKET,
        Key=key,
        Body=body,
        ContentType="application/x-ndjson",
    )
    return key


def main():
    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)

    s3 = make_s3_client()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # commit manual setelah sukses simpan ke MinIO
    })
    consumer.subscribe([KAFKA_TOPIC])

    log.info(
        "Raw Archiver mulai: topic='%s' group='%s' -> s3://%s (flush tiap %d pesan / %.0fs)",
        KAFKA_TOPIC, KAFKA_GROUP, MINIO_BUCKET, FLUSH_MAX_RECORDS, FLUSH_INTERVAL_SEC,
    )

    buffer: list[bytes] = []
    last_flush = time.time()
    total_archived = 0
    total_files = 0

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka consumer error: %s", msg.error())
                else:
                    buffer.append(msg.value())

            should_flush = (
                len(buffer) >= FLUSH_MAX_RECORDS
                or (buffer and (time.time() - last_flush) >= FLUSH_INTERVAL_SEC)
            )
            if should_flush:
                try:
                    key = upload_batch(s3, buffer)
                    consumer.commit(asynchronous=False)
                    total_archived += len(buffer)
                    total_files += 1
                    log.info(
                        "Tersimpan s3://%s/%s (%d pesan | total=%d pesan, %d file)",
                        MINIO_BUCKET, key, len(buffer), total_archived, total_files,
                    )
                    buffer.clear()
                    last_flush = time.time()
                except (BotoCoreError, ClientError, Exception) as exc:
                    log.error(
                        "Gagal upload ke MinIO (%s). Offset TIDAK di-commit, coba lagi 5 detik...",
                        exc,
                    )
                    time.sleep(5)

        # Flush sisa buffer saat shutdown
        if buffer:
            try:
                key = upload_batch(s3, buffer)
                consumer.commit(asynchronous=False)
                log.info("Shutdown flush berhasil: s3://%s/%s (%d pesan)",
                         MINIO_BUCKET, key, len(buffer))
            except Exception as exc:
                log.error("Shutdown flush gagal: %s", exc)
    finally:
        consumer.close()
        log.info("Raw Archiver berhenti.")


if __name__ == "__main__":
    main()
