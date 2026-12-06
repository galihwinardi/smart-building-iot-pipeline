#!/bin/bash
# =====================================================================
# Inisialisasi Role-Based Access Control (RBAC) & Database Airflow
# Dijalankan otomatis satu kali oleh PostgreSQL saat container pertama
# kali dibuat. Password dibaca dari environment variable (.env), bukan
# ditulis di dalam file SQL.
# =====================================================================
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- 1. User untuk pipeline (Spark / Airflow): boleh baca & tulis data, bukan superuser
    CREATE ROLE ${DB_PIPELINE_USER} WITH LOGIN PASSWORD '${DB_PIPELINE_PASSWORD}';
    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${DB_PIPELINE_USER};
    GRANT USAGE ON SCHEMA public TO ${DB_PIPELINE_USER};
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO ${DB_PIPELINE_USER};
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ${DB_PIPELINE_USER};
    ALTER DEFAULT PRIVILEGES IN SCHEMA public
        GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ${DB_PIPELINE_USER};
    ALTER DEFAULT PRIVILEGES IN SCHEMA public
        GRANT USAGE, SELECT ON SEQUENCES TO ${DB_PIPELINE_USER};

    -- 2. User untuk dashboard (Grafana) & monitoring (Prometheus): HANYA boleh membaca (SELECT + pg_monitor) -> Least Privilege
    CREATE ROLE ${DB_READER_USER} WITH LOGIN PASSWORD '${DB_READER_PASSWORD}';
    GRANT pg_monitor TO ${DB_READER_USER};
    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${DB_READER_USER};
    GRANT USAGE ON SCHEMA public TO ${DB_READER_USER};
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO ${DB_READER_USER};
    ALTER DEFAULT PRIVILEGES IN SCHEMA public
        GRANT SELECT ON TABLES TO ${DB_READER_USER};

    -- 3. User & database terpisah untuk metadata Apache Airflow (Tahap 5)
    CREATE ROLE ${AIRFLOW_DB_USER} WITH LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE ${AIRFLOW_DB_NAME} OWNER ${AIRFLOW_DB_USER};
EOSQL

echo "RBAC roles (${DB_PIPELINE_USER}, ${DB_READER_USER}) dan database ${AIRFLOW_DB_NAME} berhasil dibuat."
