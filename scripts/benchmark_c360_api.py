#!/usr/bin/env python3
"""Benchmark có giới hạn cho C360 API; chỉ xuất metric tổng hợp, không in PII."""

import concurrent.futures
import os
import statistics
import threading
import time

import psycopg2
import requests


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


BASE_URL = os.getenv("C360_API_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
API_KEY = required_env("C360_MASTER_API_KEY")
THREAD_LOCAL = threading.local()


def session() -> requests.Session:
    if not hasattr(THREAD_LOCAL, "session"):
        value = requests.Session()
        value.headers.update(
            {
                "X-API-Key": API_KEY,
                "Accept-Encoding": "gzip",
            }
        )
        THREAD_LOCAL.session = value
    return THREAD_LOCAL.session


def percentile(values, pct):
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * pct)))
    return ordered[index]


def execute_request(method, path, expected, *, params=None, json_body=None, timeout=20):
    started = time.perf_counter()
    try:
        response = session().request(
            method,
            f"{BASE_URL}{path}",
            params=params,
            json=json_body,
            timeout=timeout,
        )
        elapsed_ms = (time.perf_counter() - started) * 1000
        return response.status_code == expected, elapsed_ms, response.status_code
    except requests.RequestException:
        return False, (time.perf_counter() - started) * 1000, 0


def benchmark(name, count, concurrency, operation):
    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        results = list(executor.map(operation, range(count)))
    wall_seconds = time.perf_counter() - started
    latencies = [item[1] for item in results]
    ok = sum(1 for item in results if item[0])
    statuses = {}
    for _, _, status_code in results:
        statuses[status_code] = statuses.get(status_code, 0) + 1
    print(
        "PERF|{name}|n={count}|c={concurrency}|ok={ok}|err={err}|"
        "p50_ms={p50:.2f}|p95_ms={p95:.2f}|p99_ms={p99:.2f}|max_ms={max_ms:.2f}|"
        "rps={rps:.2f}|statuses={statuses}".format(
            name=name,
            count=count,
            concurrency=concurrency,
            ok=ok,
            err=count - ok,
            p50=statistics.median(latencies),
            p95=percentile(latencies, 0.95),
            p99=percentile(latencies, 0.99),
            max_ms=max(latencies),
            rps=count / wall_seconds,
            statuses=statuses,
        )
    )
    return ok == count


def load_fixtures():
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "vss_admin"),
        password=required_env("DB_PASS"),
        dbname=os.getenv("DB_NAME", "datahub"),
        application_name="c360_benchmark_fixture_readonly",
    )
    conn.set_session(readonly=True, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ma_cd, ho_ten
                FROM c360.thong_tin_ca_nhan
                WHERE ma_cd >= '0000100000' AND ho_ten IS NOT NULL
                ORDER BY ma_cd
                LIMIT 1000;
                """
            )
            rows = cur.fetchall()
        if len(rows) < 1000:
            raise RuntimeError("Không đủ 1.000 fixture cho benchmark")
        return [row[0] for row in rows], rows[0][1]
    finally:
        conn.rollback()
        conn.close()


def main():
    codes, full_name = load_fixtures()
    checks = []
    checks.append(
        benchmark(
            "single_c20",
            150,
            20,
            lambda i: execute_request("GET", f"/api/v1/ca-nhan/{codes[i % len(codes)]}", 200),
        )
    )
    checks.append(
        benchmark(
            "batch100_c5",
            30,
            5,
            lambda _i: execute_request(
                "POST",
                "/api/v1/ca-nhan/tra-cuu-lo",
                200,
                json_body={"ma_danh_sach": codes[:100]},
            ),
        )
    )
    checks.append(
        benchmark(
            "batch1000_c2",
            10,
            2,
            lambda _i: execute_request(
                "POST",
                "/api/v1/ca-nhan/tra-cuu-lo",
                200,
                json_body={"ma_danh_sach": codes},
                timeout=30,
            ),
        )
    )
    checks.append(
        benchmark(
            "search_name_c5",
            30,
            5,
            lambda _i: execute_request(
                "GET",
                "/api/v1/ca-nhan/tim-kiem",
                200,
                params={"ho_ten": full_name, "page_size": 10},
            ),
        )
    )
    checks.append(
        benchmark(
            "reject_bad_province_c10",
            50,
            10,
            lambda _i: execute_request(
                "GET",
                "/api/v1/ca-nhan/tim-kiem",
                400,
                params={"ho_ten": full_name, "ma_tinh": "ABC"},
                timeout=5,
            ),
        )
    )
    checks.append(
        benchmark(
            "cdc1000_c5",
            20,
            5,
            lambda _i: execute_request(
                "GET",
                "/api/v1/ca-nhan/thay-doi",
                200,
                params={"limit": 1000},
                timeout=30,
            ),
        )
    )
    health = requests.get(f"{BASE_URL}/health", timeout=5)
    print(f"HEALTH_AFTER={health.status_code}")
    if not all(checks) or health.status_code != 200:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
