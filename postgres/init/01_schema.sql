-- =====================================================================
-- Smart Building IoT — Skema Data Warehouse / Processed Storage
-- Database: smartbuilding (PostgreSQL 16)
--
-- Desain menggunakan Star Schema sederhana:
--   - Tabel Dimensi : dim_sensors (metadata ruangan & batas normal)
--   - Tabel Fakta   : sensor_readings_clean, sensor_window_1m,
--                     sensor_alerts, daily_room_summary, weather_hourly
--   - Audit Kualitas: sensor_quarantine, data_quality_metrics
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. Tabel Dimensi: Master Sensor & Ruangan
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_sensors (
    sensor_id          VARCHAR(20) PRIMARY KEY,
    room_id            VARCHAR(10) NOT NULL UNIQUE,
    floor              SMALLINT NOT NULL CHECK (floor BETWEEN 1 AND 10),
    room_type          VARCHAR(20) NOT NULL,
    temp_min_c         DOUBLE PRECISION NOT NULL,
    temp_max_c         DOUBLE PRECISION NOT NULL,
    co2_threshold_ppm  DOUBLE PRECISION NOT NULL,
    power_max_watt     DOUBLE PRECISION NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed 20 sensor (4 lantai x 5 ruangan, R105 adalah ruang server)
INSERT INTO dim_sensors (
    sensor_id, room_id, floor, room_type,
    temp_min_c, temp_max_c, co2_threshold_ppm, power_max_watt
) VALUES
    ('SNS-R101', 'R101', 1, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R102', 'R102', 1, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R103', 'R103', 1, 'meeting', 20.0, 27.0, 1200.0, 2500.0),
    ('SNS-R104', 'R104', 1, 'pantry',  20.0, 30.0, 1000.0, 3000.0),
    ('SNS-R105', 'R105', 1, 'server',  16.0, 23.0, 1000.0, 8000.0),

    ('SNS-R201', 'R201', 2, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R202', 'R202', 2, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R203', 'R203', 2, 'meeting', 20.0, 27.0, 1200.0, 2500.0),
    ('SNS-R204', 'R204', 2, 'pantry',  20.0, 30.0, 1000.0, 3000.0),
    ('SNS-R205', 'R205', 2, 'lobby',   20.0, 30.0, 1000.0, 2000.0),

    ('SNS-R301', 'R301', 3, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R302', 'R302', 3, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R303', 'R303', 3, 'meeting', 20.0, 27.0, 1200.0, 2500.0),
    ('SNS-R304', 'R304', 3, 'pantry',  20.0, 30.0, 1000.0, 3000.0),
    ('SNS-R305', 'R305', 3, 'lobby',   20.0, 30.0, 1000.0, 2000.0),

    ('SNS-R401', 'R401', 4, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R402', 'R402', 4, 'office',  20.0, 28.0, 1000.0, 4000.0),
    ('SNS-R403', 'R403', 4, 'meeting', 20.0, 27.0, 1200.0, 2500.0),
    ('SNS-R404', 'R404', 4, 'pantry',  20.0, 30.0, 1000.0, 3000.0),
    ('SNS-R405', 'R405', 4, 'lobby',   20.0, 30.0, 1000.0, 2000.0)
ON CONFLICT (sensor_id) DO NOTHING;

-- ---------------------------------------------------------------------
-- 2. Silver Layer: Data Sensor Bersih (Hasil Validasi & Cleaning)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sensor_readings_clean (
    event_id        UUID PRIMARY KEY,
    sensor_id       VARCHAR(20) NOT NULL REFERENCES dim_sensors(sensor_id),
    event_time      TIMESTAMPTZ NOT NULL,
    temperature_c   DOUBLE PRECISION NOT NULL CHECK (temperature_c BETWEEN -10 AND 60),
    humidity_pct    DOUBLE PRECISION NOT NULL CHECK (humidity_pct BETWEEN 0 AND 100),
    co2_ppm         DOUBLE PRECISION NOT NULL CHECK (co2_ppm BETWEEN 300 AND 10000),
    power_watt      DOUBLE PRECISION NOT NULL CHECK (power_watt >= 0 AND power_watt <= 50000),
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_readings_event_time
    ON sensor_readings_clean (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_readings_sensor_time
    ON sensor_readings_clean (sensor_id, event_time DESC);

-- ---------------------------------------------------------------------
-- 3. Quarantine Layer: Data Kotor yang Ditolak (Audit Data Quality)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sensor_quarantine (
    quarantine_id     BIGSERIAL PRIMARY KEY,
    event_id          VARCHAR(64),
    sensor_id         VARCHAR(32),
    raw_payload       TEXT NOT NULL,
    rejection_reason  VARCHAR(100) NOT NULL,
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_detected_at
    ON sensor_quarantine (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_quarantine_reason
    ON sensor_quarantine (rejection_reason);

-- ---------------------------------------------------------------------
-- 4. Gold Layer (Streaming): Agregasi Window 1 Menit
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sensor_window_1m (
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    sensor_id         VARCHAR(20) NOT NULL REFERENCES dim_sensors(sensor_id),
    avg_temp_c        DOUBLE PRECISION,
    min_temp_c        DOUBLE PRECISION,
    max_temp_c        DOUBLE PRECISION,
    avg_humidity_pct  DOUBLE PRECISION,
    avg_co2_ppm       DOUBLE PRECISION,
    max_co2_ppm       DOUBLE PRECISION,
    avg_power_watt    DOUBLE PRECISION,
    record_count      INTEGER NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, sensor_id)
);

CREATE INDEX IF NOT EXISTS idx_window_1m_start
    ON sensor_window_1m (window_start DESC);

-- ---------------------------------------------------------------------
-- 5. Gold Layer (Streaming): Peringatan Real-Time (Alerts)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sensor_alerts (
    alert_id         BIGSERIAL PRIMARY KEY,
    event_id         VARCHAR(64),
    sensor_id        VARCHAR(20) NOT NULL REFERENCES dim_sensors(sensor_id),
    alert_time       TIMESTAMPTZ NOT NULL,
    alert_type       VARCHAR(50) NOT NULL,
    severity         VARCHAR(20) NOT NULL,
    metric_value     DOUBLE PRECISION NOT NULL,
    threshold_value  DOUBLE PRECISION NOT NULL,
    message          TEXT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, alert_type)
);

CREATE INDEX IF NOT EXISTS idx_alerts_time
    ON sensor_alerts (alert_time DESC);

-- ---------------------------------------------------------------------
-- 6. External Batch Data: Cuaca Luar Ruangan (Open-Meteo REST API)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS weather_hourly (
    weather_time          TIMESTAMPTZ PRIMARY KEY,
    city                  VARCHAR(50) NOT NULL,
    outdoor_temp_c        DOUBLE PRECISION NOT NULL,
    outdoor_humidity_pct  DOUBLE PRECISION,
    wind_speed_kmh        DOUBLE PRECISION,
    weather_code          INTEGER,
    fetched_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------
-- 7. Gold Layer (Batch): Rekap Harian per Ruangan (Sensor + Cuaca)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS daily_room_summary (
    summary_date              DATE NOT NULL,
    sensor_id                 VARCHAR(20) NOT NULL REFERENCES dim_sensors(sensor_id),
    total_readings            INTEGER NOT NULL,
    avg_temp_c                DOUBLE PRECISION,
    min_temp_c                DOUBLE PRECISION,
    max_temp_c                DOUBLE PRECISION,
    avg_humidity_pct          DOUBLE PRECISION,
    avg_co2_ppm               DOUBLE PRECISION,
    max_co2_ppm               DOUBLE PRECISION,
    avg_power_watt            DOUBLE PRECISION,
    estimated_energy_kwh      DOUBLE PRECISION,
    avg_outdoor_temp_c        DOUBLE PRECISION,
    temp_diff_indoor_outdoor  DOUBLE PRECISION,
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (summary_date, sensor_id)
);

CREATE INDEX IF NOT EXISTS idx_daily_summary_date
    ON daily_room_summary (summary_date DESC);

-- ---------------------------------------------------------------------
-- 8. Data Quality Metrics (Untuk Monitoring & Evaluasi)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS data_quality_metrics (
    metric_id            BIGSERIAL PRIMARY KEY,
    measured_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    pipeline_stage       VARCHAR(30) NOT NULL,
    total_records        INTEGER NOT NULL,
    valid_records        INTEGER NOT NULL,
    quarantined_records  INTEGER NOT NULL,
    missing_count        INTEGER NOT NULL DEFAULT 0,
    invalid_count        INTEGER NOT NULL DEFAULT 0,
    bad_format_count     INTEGER NOT NULL DEFAULT 0,
    duplicate_count      INTEGER NOT NULL DEFAULT 0,
    quality_score_pct    DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dq_metrics_time
    ON data_quality_metrics (measured_at DESC);

-- ---------------------------------------------------------------------
-- 9. Notifikasi Orkestrasi Pipeline (Airflow Failure / Success Audit)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pipeline_notifications (
    notification_id  BIGSERIAL PRIMARY KEY,
    notified_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dag_id           VARCHAR(100) NOT NULL,
    task_id          VARCHAR(100) NOT NULL,
    run_id           VARCHAR(150) NOT NULL,
    event_type       VARCHAR(30) NOT NULL,
    severity         VARCHAR(20) NOT NULL,
    message          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_notifications_time
    ON pipeline_notifications (notified_at DESC);

-- ---------------------------------------------------------------------
-- 10. View Bantu: Pembacaan Terakhir Tiap Sensor
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW v_latest_sensor_status AS
SELECT DISTINCT ON (d.sensor_id)
    d.sensor_id,
    d.room_id,
    d.floor,
    d.room_type,
    r.event_time,
    r.temperature_c,
    r.humidity_pct,
    r.co2_ppm,
    r.power_watt
FROM dim_sensors d
LEFT JOIN sensor_readings_clean r ON d.sensor_id = r.sensor_id
ORDER BY d.sensor_id, r.event_time DESC;
