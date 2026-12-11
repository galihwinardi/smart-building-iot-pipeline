#!/usr/bin/env python3
"""
Automated End-to-End Test Suite — Smart Building IoT Data Pipeline
==================================================================
Menjalankan 6 jenis pengujian wajib sesuai ketentuan Tugas Akhir:
  1. Functional Testing   : cek seluruh 13 komponen & layanan aktif
  2. Integration Testing  : kirim event end-to-end Kafka -> Spark -> Postgres -> Grafana
  3. Data Quality Testing : kirim 5 kasus uji terkontrol (valid, missing, invalid, bad_format, duplicate)
  4. Performance Testing  : ukur latency, throughput, execution time batch, & RAM/CPU container
  5. Failure Handling     : uji auto-retry/alert Airflow + simulasi MinIO down & auto-recovery
  6. Security Testing     : uji RBAC PostgreSQL, auth UI, bind localhost, non-root, & audit secret Git

Menghasilkan ringkasan PASS/FAIL di terminal serta laporan bukti terstruktur di `tests/last_test_results.json`.
"""

import base64
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone

ROOT_DIR = pathlib.Path(__file__).resolve().parent.parent
ENV_PATH = ROOT_DIR / ".env"
RESULTS_PATH = ROOT_DIR / "tests" / "last_test_results.json"

# Pastikan binary docker tersedia di PATH (macOS Docker Desktop)
DOCKER_ENV = os.environ.copy()
DOCKER_ENV["PATH"] = f"{os.path.expanduser('~')}/.docker/bin:{DOCKER_ENV.get('PATH', '')}"


def load_env() -> dict:
    env = {}
    for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    return env


def run_cmd(cmd: list, check: bool = True, input_text: str = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(ROOT_DIR),
        env=DOCKER_ENV,
        input=input_text,
        text=True,
        capture_output=True,
        check=check,
    )


def pg_query(sql: str, user: str = "sb_admin", db: str = "smartbuilding") -> tuple:
    res = run_cmd(
        ["docker", "exec", "postgres", "psql", "-U", user, "-d", db, "-t", "-A", "-c", sql],
        check=False,
    )
    return res.returncode, res.stdout.strip(), res.stderr.strip()


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def http_get(url: str, auth: tuple = None, timeout: int = 10, follow_redirects: bool = True) -> tuple:
    req = urllib.request.Request(url)
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    opener = urllib.request.build_opener() if follow_redirects else urllib.request.build_opener(_NoRedirect)
    try:
        with opener.open(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except Exception as e:
        return 0, str(e)


def produce_kafka_messages(messages: list) -> None:
    """Mengirim daftar dict JSON ke topic Kafka `sensor.raw` via kafka-console-producer."""
    lines = []
    for msg in messages:
        key = msg.get("sensor_id") or "SNS-TEST"
        lines.append(f"{key}\t{json.dumps(msg)}")
    payload = "\n".join(lines) + "\n"
    run_cmd(
        [
            "docker", "exec", "-i", "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092",
            "--topic", "sensor.raw",
            "--property", "parse.key=true",
            "--property", "key.separator=\t",
        ],
        input_text=payload,
    )


# =====================================================================
# 1. FUNCTIONAL TESTING
# =====================================================================
def test_functional(env: dict) -> dict:
    print("\n[1/6] FUNCTIONAL TESTING — Memeriksa seluruh layanan pipeline...")
    expected_services = [
        "kafka", "kafka-ui", "simulator", "minio", "raw-archiver",
        "postgres", "adminer", "spark-streaming",
        "airflow-webserver", "airflow-scheduler",
        "postgres-exporter", "prometheus", "grafana",
    ]
    ps = run_cmd(["docker", "compose", "ps", "--format", "{{.Name}}|{{.State}}|{{.Health}}"])
    running = {}
    for line in ps.stdout.strip().splitlines():
        if "|" in line:
            name, state, health = line.split("|", 2)
            running[name] = {"state": state, "health": health}

    missing_or_down = [s for s in expected_services if running.get(s, {}).get("state") != "running"]

    # Cek HTTP endpoint utama
    endpoints = {
        "airflow_health": http_get("http://127.0.0.1:8080/health")[0],
        "grafana_health": http_get("http://127.0.0.1:3000/api/health")[0],
        "prometheus_ready": http_get("http://127.0.0.1:9090/-/ready")[0],
        "spark_metrics": http_get("http://127.0.0.1:8001/metrics")[0],
        "spark_ui": http_get("http://127.0.0.1:4040/api/v1/applications")[0],
        "minio_health": http_get("http://127.0.0.1:9000/minio/health/live")[0],
    }

    # Cek jumlah baris seluruh tabel utama PostgreSQL
    _, tbl_out, _ = pg_query("""
        SELECT 'dim_sensors:' || COUNT(*) FROM dim_sensors
        UNION ALL SELECT 'sensor_readings_clean:' || COUNT(*) FROM sensor_readings_clean
        UNION ALL SELECT 'sensor_quarantine:' || COUNT(*) FROM sensor_quarantine
        UNION ALL SELECT 'sensor_window_1m:' || COUNT(*) FROM sensor_window_1m
        UNION ALL SELECT 'sensor_alerts:' || COUNT(*) FROM sensor_alerts
        UNION ALL SELECT 'weather_hourly:' || COUNT(*) FROM weather_hourly
        UNION ALL SELECT 'daily_room_summary:' || COUNT(*) FROM daily_room_summary
        UNION ALL SELECT 'data_quality_metrics:' || COUNT(*) FROM data_quality_metrics
        UNION ALL SELECT 'pipeline_notifications:' || COUNT(*) FROM pipeline_notifications;
    """)
    table_counts = dict(line.split(":") for line in tbl_out.splitlines() if ":" in line)
    table_counts = {k: int(v) for k, v in table_counts.items()}

    passed = (
        len(missing_or_down) == 0
        and all(code == 200 for code in endpoints.values())
        and all(cnt > 0 for cnt in table_counts.values())
    )
    print(f"  -> Services up: {len(expected_services) - len(missing_or_down)}/{len(expected_services)} | "
          f"Endpoints 200 OK: {all(c == 200 for c in endpoints.values())} | "
          f"All 9 tables populated: {all(v > 0 for v in table_counts.values())} | "
          f"STATUS: {'PASS' if passed else 'FAIL'}")
    return {
        "passed": passed,
        "services_checked": len(expected_services),
        "missing_or_down": missing_or_down,
        "endpoints": endpoints,
        "table_counts": table_counts,
    }


# =====================================================================
# 2 & 3. INTEGRATION + DATA QUALITY TESTING (Controlled End-to-End Injection)
# =====================================================================
def test_integration_and_data_quality(env: dict) -> tuple:
    print("\n[2/6 & 3/6] INTEGRATION & DATA QUALITY TESTING — Injeksi 6 pesan uji terkontrol ke Kafka...")
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    id_valid = str(uuid.uuid4())
    id_missing = str(uuid.uuid4())
    id_invalid = str(uuid.uuid4())
    id_bad_fmt = str(uuid.uuid4())
    id_unknown = str(uuid.uuid4())

    test_msgs = [
        # 1. Valid -> harus masuk sensor_readings_clean
        {
            "event_id": id_valid, "sensor_id": "SNS-R101", "room_id": "R101", "floor": 1,
            "room_type": "office", "event_time": now_iso,
            "temperature_c": 24.5, "humidity_pct": 55.0, "co2_ppm": 520.0, "power_watt": 1100.0,
        },
        # 2. Duplicate dari id_valid -> harus masuk sensor_quarantine (DUPLICATE)
        {
            "event_id": id_valid, "sensor_id": "SNS-R101", "room_id": "R101", "floor": 1,
            "room_type": "office", "event_time": now_iso,
            "temperature_c": 24.5, "humidity_pct": 55.0, "co2_ppm": 520.0, "power_watt": 1100.0,
        },
        # 3. Missing value (temperature_c = None) -> sensor_quarantine (MISSING_VALUE)
        {
            "event_id": id_missing, "sensor_id": "SNS-R102", "room_id": "R102", "floor": 1,
            "room_type": "office", "event_time": now_iso,
            "temperature_c": None, "humidity_pct": 55.0, "co2_ppm": 500.0, "power_watt": 900.0,
        },
        # 4. Invalid range (suhu 999.9 C) -> sensor_quarantine (INVALID_RANGE)
        {
            "event_id": id_invalid, "sensor_id": "SNS-R103", "room_id": "R103", "floor": 1,
            "room_type": "meeting", "event_time": now_iso,
            "temperature_c": 999.9, "humidity_pct": 55.0, "co2_ppm": 500.0, "power_watt": 900.0,
        },
        # 5. Bad format (koma desimal "25,5") -> sensor_quarantine (BAD_FORMAT)
        {
            "event_id": id_bad_fmt, "sensor_id": "SNS-R104", "room_id": "R104", "floor": 1,
            "room_type": "pantry", "event_time": now_iso,
            "temperature_c": "25,5", "humidity_pct": 55.0, "co2_ppm": 500.0, "power_watt": 900.0,
        },
        # 6. Unknown sensor -> sensor_quarantine (UNKNOWN_SENSOR)
        {
            "event_id": id_unknown, "sensor_id": "SNS-R999", "room_id": "R999", "floor": 9,
            "room_type": "office", "event_time": now_iso,
            "temperature_c": 24.0, "humidity_pct": 55.0, "co2_ppm": 500.0, "power_watt": 900.0,
        },
    ]

    t_send = time.time()
    produce_kafka_messages(test_msgs)

    # Tunggu Spark Streaming memproses micro-batch (trigger tiap 15 detik, max tunggu 40 detik)
    clean_found = False
    e2e_latency = None
    for _ in range(20):
        _, out, _ = pg_query(f"SELECT COUNT(*) FROM sensor_readings_clean WHERE event_id = '{id_valid}';")
        if out == "1":
            clean_found = True
            e2e_latency = round(time.time() - t_send, 2)
            break
        time.sleep(2)

    # Cek hasil quarantine untuk ke-5 kasus kotor
    q_checks = {}
    for label, eid, expected_reason in [
        ("duplicate", id_valid, "DUPLICATE"),
        ("missing_value", id_missing, "MISSING_VALUE"),
        ("invalid_range", id_invalid, "INVALID_RANGE"),
        ("bad_format", id_bad_fmt, "BAD_FORMAT"),
        ("unknown_sensor", id_unknown, "UNKNOWN_SENSOR"),
    ]:
        _, reason, _ = pg_query(
            f"SELECT rejection_reason FROM sensor_quarantine WHERE event_id = '{eid}' ORDER BY quarantine_id DESC LIMIT 1;"
        )
        q_checks[label] = {"expected": expected_reason, "actual": reason, "ok": reason == expected_reason}

    # Cek Grafana bisa membaca data PostgreSQL & Prometheus
    gf_auth = (env["GRAFANA_ADMIN_USER"], env["GRAFANA_ADMIN_PASSWORD"])
    pg_ds_status, pg_ds_body = http_get(
        "http://127.0.0.1:3000/api/datasources/uid/pg-smartbuilding/health", auth=gf_auth
    )
    prom_ds_status, prom_ds_body = http_get(
        "http://127.0.0.1:3000/api/datasources/uid/prom-smartbuilding/health", auth=gf_auth
    )

    # Statistik DQ agregat (sebelum vs sesudah pemrosesan)
    _, dq_breakdown_raw, _ = pg_query("""
        SELECT rejection_reason || ':' || COUNT(*)
        FROM sensor_quarantine
        GROUP BY rejection_reason
        ORDER BY COUNT(*) DESC;
    """)
    dq_breakdown = dict(line.split(":") for line in dq_breakdown_raw.splitlines() if ":" in line)
    dq_breakdown = {k: int(v) for k, v in dq_breakdown.items()}

    integration_passed = clean_found and pg_ds_status == 200 and prom_ds_status == 200
    dq_passed = clean_found and all(v["ok"] for v in q_checks.values())

    print(f"  -> [Integration] Event {id_valid[:8]}... mengalir Kafka->Spark->Postgres dalam {e2e_latency}s | "
          f"Grafana DS OK | STATUS: {'PASS' if integration_passed else 'FAIL'}")
    print(f"  -> [Data Quality] 5/5 kasus kotor terdeteksi tepat: { {k: v['actual'] for k, v in q_checks.items()} } | "
          f"STATUS: {'PASS' if dq_passed else 'FAIL'}")

    integration_res = {
        "passed": integration_passed,
        "test_event_id": id_valid,
        "clean_row_found": clean_found,
        "end_to_end_latency_seconds": e2e_latency,
        "grafana_postgres_health": pg_ds_body,
        "grafana_prometheus_health": prom_ds_body,
    }
    dq_res = {
        "passed": dq_passed,
        "controlled_cases": q_checks,
        "cumulative_quarantine_breakdown": dq_breakdown,
    }
    return integration_res, dq_res


# =====================================================================
# 4. PERFORMANCE TESTING
# =====================================================================
def test_performance(env: dict) -> dict:
    print("\n[4/6] PERFORMANCE TESTING — Mengukur throughput, latency, query time & resource utilization...")
    # 1. Metrik dari Prometheus
    def prom_scalar(expr: str):
        import urllib.parse
        code, body = http_get(
            f"http://127.0.0.1:9090/api/v1/query?query={urllib.parse.quote(expr)}"
        )
        if code != 200:
            return None
        res = json.loads(body).get("data", {}).get("result", [])
        return round(float(res[0]["value"][1]), 4) if res else None

    throughput_msg_s = prom_scalar("sum(rate(pipeline_streaming_records_total[5m]))")
    etl_latency_s = prom_scalar('pipeline_streaming_batch_latency_seconds{query="etl"}')
    win_latency_s = prom_scalar('pipeline_streaming_batch_latency_seconds{query="window"}')
    dq_score_pct = prom_scalar("pipeline_streaming_quality_score_pct")
    pg_db_size_mb = prom_scalar('pg_database_size_bytes{datname="smartbuilding"} / 1048576')

    # 2. Ukur waktu query analitik PostgreSQL (simulasi query dashboard Grafana)
    t_q = time.time()
    pg_query("""
        SELECT d.room_type, COUNT(*), ROUND(AVG(w.avg_temp_c)::numeric, 2), ROUND(AVG(w.avg_power_watt)::numeric, 1)
        FROM sensor_window_1m w JOIN dim_sensors d ON w.sensor_id = d.sensor_id
        GROUP BY d.room_type;
    """)
    pg_agg_query_ms = round((time.time() - t_q) * 1000, 2)

    # 3. Resource utilization seluruh container
    stats_out = run_cmd([
        "docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"
    ]).stdout.strip().splitlines()
    resources = {}
    for line in stats_out:
        if "|" in line:
            name, cpu, mem = line.split("|", 2)
            resources[name] = {"cpu": cpu, "memory": mem}

    # 4. Catat kinerja Spark Batch terakhir dari data_quality_metrics
    _, batch_info, _ = pg_query("""
        SELECT total_records || '|' || valid_records || '|' || quality_score_pct
        FROM data_quality_metrics WHERE pipeline_stage = 'batch'
        ORDER BY measured_at DESC LIMIT 1;
    """)
    batch_parts = batch_info.split("|") if "|" in batch_info else ["0", "0", "0"]

    passed = (
        etl_latency_s is not None and etl_latency_s < 10.0
        and throughput_msg_s is not None and throughput_msg_s > 0
        and len(resources) >= 13
    )
    print(f"  -> Throughput={throughput_msg_s} msg/s | ETL latency={etl_latency_s}s | "
          f"Window latency={win_latency_s}s | PG query={pg_agg_query_ms}ms | "
          f"DB size={pg_db_size_mb}MB | STATUS: {'PASS' if passed else 'FAIL'}")

    return {
        "passed": passed,
        "streaming_throughput_msg_per_sec": throughput_msg_s,
        "etl_microbatch_latency_sec": etl_latency_s,
        "window_microbatch_latency_sec": win_latency_s,
        "latest_dq_score_pct": dq_score_pct,
        "postgres_agg_query_ms": pg_agg_query_ms,
        "postgres_db_size_mb": pg_db_size_mb,
        "latest_batch_records": {"total": int(batch_parts[0]), "valid": int(batch_parts[1]), "dq_pct": float(batch_parts[2])},
        "container_resources": resources,
    }


# =====================================================================
# 5. FAILURE HANDLING TESTING (Airflow Retry/Alert + Live MinIO Outage Recovery)
# =====================================================================
def test_failure_handling(env: dict) -> dict:
    print("\n[5/6] FAILURE HANDLING TESTING — Uji Airflow retry/alert + simulasi gangguan MinIO...")

    # 5A. Verifikasi bukti Airflow retry & failure notification di DB
    _, retry_state, _ = pg_query(
        "SELECT try_number || '|' || state FROM task_instance "
        "WHERE dag_id='smartbuilding_failure_demo' AND task_id='simulate_transient_failure_then_recover' "
        "ORDER BY start_date DESC LIMIT 1;",
        user="airflow", db="airflow",
    )
    _, notif_cnt, _ = pg_query(
        "SELECT COUNT(*) FROM pipeline_notifications WHERE event_type='TASK_FAILURE' AND severity='CRITICAL';"
    )
    airflow_retry_ok = (retry_state == "2|success")
    airflow_alert_ok = (int(notif_cnt or "0") >= 1)

    # 5B. Live fault injection: matikan MinIO sementara hingga siklus flush raw-archiver gagal, lalu nyalakan lagi!
    since_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print("  -> Menghentikan container MinIO sementara (menunggu raw-archiver mendeteksi gangguan storage)...")
    run_cmd(["docker", "compose", "stop", "minio"])

    def recent_archiver_logs() -> str:
        raw = run_cmd(["docker", "logs", "--tail", "40", "raw-archiver"], check=False).stderr
        return "\n".join(line for line in raw.splitlines() if line[:19] >= since_str)

    error_logged = False
    for _ in range(18):
        time.sleep(2)
        logs_during_outage = recent_archiver_logs()
        if ("Gagal upload ke MinIO" in logs_during_outage) or ("Offset TIDAK di-commit" in logs_during_outage):
            error_logged = True
            break

    print("  -> Menyalakan kembali container MinIO (menguji auto-recovery)...")
    run_cmd(["docker", "compose", "start", "minio"])

    # Tunggu MinIO healthy & raw-archiver berhasil menyimpan file kembali
    recovered = False
    for _ in range(20):
        time.sleep(3)
        logs_after = recent_archiver_logs()
        if "Tersimpan s3://raw-sensor/" in logs_after:
            recovered = True
            break

    # Pastikan Prometheus kembali melihat MinIO UP
    minio_health_code, _ = http_get("http://127.0.0.1:9000/minio/health/live")

    passed = airflow_retry_ok and airflow_alert_ok and error_logged and recovered and (minio_health_code == 200)
    print(f"  -> Airflow auto-retry={airflow_retry_ok} ({retry_state}) | Failure alert DB={airflow_alert_ok} | "
          f"MinIO outage error logged={error_logged} | Auto-recovery={recovered} | "
          f"STATUS: {'PASS' if passed else 'FAIL'}")

    return {
        "passed": passed,
        "airflow_transient_retry": retry_state,
        "airflow_failure_notifications_count": int(notif_cnt or "0"),
        "minio_outage_error_detected_by_archiver": error_logged,
        "raw_archiver_auto_recovered": recovered,
        "minio_health_after_recovery": minio_health_code,
    }


# =====================================================================
# 6. SECURITY TESTING
# =====================================================================
def test_security(env: dict) -> dict:
    print("\n[6/6] SECURITY TESTING — Validasi RBAC, autentikasi UI, binding jaringan, non-root, & kebersihan secret...")

    # 6A. PostgreSQL RBAC: dashboard_reader boleh SELECT, ditolak DELETE/INSERT
    sel_rc, sel_out, _ = pg_query("SELECT COUNT(*) FROM dim_sensors;", user=env["DB_READER_USER"])
    del_rc, _, del_err = pg_query("DELETE FROM dim_sensors WHERE sensor_id='SNS-R101';", user=env["DB_READER_USER"])
    ins_rc, _, ins_err = pg_query(
        "INSERT INTO dim_sensors VALUES ('SNS-HACK','R999',9,'office',20,28,1000,1000);",
        user=env["DB_READER_USER"],
    )
    rbac_ok = (sel_rc == 0 and sel_out == "20" and del_rc != 0 and "permission denied" in del_err and ins_rc != 0)

    # 6B. Web UI Authentication (akses tanpa kredensial wajib ditolak / redirect login)
    grafana_unauth, _ = http_get("http://127.0.0.1:3000/api/search", follow_redirects=False)
    airflow_unauth, _ = http_get("http://127.0.0.1:8080/api/v1/dags", follow_redirects=False)
    kafkaui_unauth, _ = http_get("http://127.0.0.1:8085/api/clusters", follow_redirects=False)
    auth_ok = (grafana_unauth == 401 and airflow_unauth == 401 and kafkaui_unauth in (401, 403, 302))

    # 6C. Network binding: seluruh port host hanya terikat ke 127.0.0.1
    ports_out = run_cmd(["docker", "compose", "ps", "--format", "{{.Name}}: {{.Ports}}"]).stdout
    exposed_public = [line for line in ports_out.splitlines() if "0.0.0.0:" in line or "::: " in line]
    localhost_only_ok = len(exposed_public) == 0

    # 6D. Secret hygiene: .env tidak di-track Git dan tidak ada nilai password asli di file tracked
    tracked = run_cmd(["git", "ls-files"]).stdout.splitlines()
    env_not_tracked = ".env" not in tracked
    secret_values = [
        v for k, v in env.items()
        if any(tok in k for tok in ("PASSWORD", "SECRET", "FERNET")) and len(v) >= 6
    ]
    leaked_files = []
    for rel in tracked:
        p = ROOT_DIR / rel
        if p.is_file():
            content = p.read_text(encoding="utf-8", errors="ignore")
            if any(sec in content for sec in secret_values):
                leaked_files.append(rel)
    secret_hygiene_ok = env_not_tracked and len(leaked_files) == 0

    # 6E. Non-root container check untuk seluruh service aplikasi buatan kita
    non_root_users = {}
    for c in ["simulator", "raw-archiver", "spark-streaming", "airflow-webserver"]:
        u = run_cmd(["docker", "exec", c, "id", "-un"]).stdout.strip()
        non_root_users[c] = u
    non_root_ok = all(u != "root" for u in non_root_users.values())

    passed = rbac_ok and auth_ok and localhost_only_ok and secret_hygiene_ok and non_root_ok
    print(f"  -> RBAC read-only={rbac_ok} | UI Auth (401)={auth_ok} | Localhost-only={localhost_only_ok} | "
          f"Secret hygiene={secret_hygiene_ok} | Non-root={non_root_ok} ({non_root_users}) | "
          f"STATUS: {'PASS' if passed else 'FAIL'}")

    return {
        "passed": passed,
        "postgres_rbac": {
            "reader_select_ok": sel_rc == 0,
            "reader_delete_denied": "permission denied" in del_err,
            "reader_insert_denied": "permission denied" in ins_err,
        },
        "ui_unauthenticated_http_codes": {
            "grafana": grafana_unauth,
            "airflow": airflow_unauth,
            "kafka_ui": kafkaui_unauth,
        },
        "localhost_only_binding": localhost_only_ok,
        "env_excluded_from_git": env_not_tracked,
        "leaked_secret_files": leaked_files,
        "non_root_containers": non_root_users,
    }


def main():
    env = load_env()
    started = datetime.now(timezone.utc).isoformat()
    print("=" * 72)
    print("SMART BUILDING IOT PIPELINE — AUTOMATED 6-ASPECT TEST SUITE")
    print("=" * 72)

    r_func = test_functional(env)
    r_int, r_dq = test_integration_and_data_quality(env)
    r_perf = test_performance(env)
    r_fail = test_failure_handling(env)
    r_sec = test_security(env)

    report = {
        "executed_at_utc": started,
        "summary": {
            "1_functional": r_func["passed"],
            "2_integration": r_int["passed"],
            "3_data_quality": r_dq["passed"],
            "4_performance": r_perf["passed"],
            "5_failure_handling": r_fail["passed"],
            "6_security": r_sec["passed"],
        },
        "details": {
            "1_functional": r_func,
            "2_integration": r_int,
            "3_data_quality": r_dq,
            "4_performance": r_perf,
            "5_failure_handling": r_fail,
            "6_security": r_sec,
        },
    }

    RESULTS_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")

    passed_all = all(report["summary"].values())
    print("\n" + "=" * 72)
    print(f"RINGKASAN: {sum(report['summary'].values())}/6 PENGUJIAN LULUS")
    for k, v in report["summary"].items():
        print(f"  - {k:22s}: {'PASS' if v else 'FAIL'}")
    print(f"Bukti lengkap tersimpan di: {RESULTS_PATH}")
    print("=" * 72)

    sys.exit(0 if passed_all else 1)


if __name__ == "__main__":
    main()
