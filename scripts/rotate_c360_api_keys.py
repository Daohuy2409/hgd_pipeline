#!/usr/bin/env python3
"""Xoay hai API key C360, không in plaintext và có kiểm tra scope trước khi chốt."""

import argparse
import hashlib
import os
import secrets
import shlex
import tempfile
from pathlib import Path
from urllib.parse import urlencode

import psycopg2
import requests


MASTER_SCOPES = {"ALL", "READ_SINGLE", "READ_BATCH", "SEARCH", "CDC_STREAM"}
READONLY_SCOPES = {"READ_SINGLE", "SEARCH"}


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


def connect_db():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "vss_admin"),
        password=required_env("DB_PASS"),
        dbname=os.getenv("DB_NAME", "datahub"),
        application_name="c360_api_key_rotation",
    )


def hash_key(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def load_search_fixture() -> str:
    conn = connect_db()
    conn.set_session(readonly=True, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ho_ten
                FROM c360.thong_tin_ca_nhan
                WHERE ma_cd >= '0000100000' AND ho_ten IS NOT NULL
                ORDER BY ma_cd
                LIMIT 1;
                """
            )
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("Không tìm thấy fixture tên để kiểm tra scope SEARCH")
            return row[0]
    finally:
        conn.rollback()
        conn.close()


def write_secret_file(path: Path, master_key: str, readonly_key: str) -> None:
    if path.exists():
        raise RuntimeError(f"Secret file đã tồn tại, không ghi đè: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    content = (
        f"C360_MASTER_API_KEY={shlex.quote(master_key)}\n"
        f"C360_READONLY_API_KEY={shlex.quote(readonly_key)}\n"
    )
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
        os.chmod(path, 0o600)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def read_secret_file(path: Path):
    values = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        key, value = raw_line.split("=", 1)
        parsed = shlex.split(value)
        if len(parsed) != 1:
            raise RuntimeError(f"Secret file không hợp lệ tại biến {key}")
        values[key] = parsed[0]
    return required_key_values(values)


def required_key_values(values):
    master_key = values.get("C360_MASTER_API_KEY", "")
    readonly_key = values.get("C360_READONLY_API_KEY", "")
    if not master_key or not readonly_key:
        raise RuntimeError("Secret file thiếu master hoặc readonly key")
    return master_key, readonly_key


def verify_scopes(base_url: str, master_key: str, readonly_key: str) -> None:
    base_url = base_url.rstrip("/")
    master = {"X-API-Key": master_key}
    readonly = {"X-API-Key": readonly_key}
    search_query = urlencode({"ho_ten": load_search_fixture(), "page_size": 1})
    checks = [
        ("master_single", "GET", "/api/v1/ca-nhan/ROTATION_TEST_NOT_FOUND", master, None, 404),
        ("master_batch", "POST", "/api/v1/ca-nhan/tra-cuu-lo", master, {"ma_danh_sach": []}, 200),
        ("master_cdc", "GET", "/api/v1/ca-nhan/thay-doi?tu_thoi_diem=2099-01-01T00:00:00", master, None, 200),
        ("readonly_single", "GET", "/api/v1/ca-nhan/ROTATION_TEST_NOT_FOUND", readonly, None, 404),
        ("readonly_search", "GET", f"/api/v1/ca-nhan/tim-kiem?{search_query}", readonly, None, 200),
        ("readonly_batch_forbidden", "POST", "/api/v1/ca-nhan/tra-cuu-lo", readonly, {"ma_danh_sach": []}, 403),
        ("readonly_cdc_forbidden", "GET", "/api/v1/ca-nhan/thay-doi", readonly, None, 403),
    ]
    for name, method, path, headers, payload, expected in checks:
        try:
            response = requests.request(
                method,
                f"{base_url}{path}",
                headers=headers,
                json=payload,
                timeout=20,
            )
        except requests.RequestException as exc:
            raise RuntimeError(f"Scope check {name} gặp lỗi transport: {type(exc).__name__}") from exc
        if response.status_code != expected:
            raise RuntimeError(
                f"Scope check {name} thất bại: expected={expected}, actual={response.status_code}"
            )


def rotate(secret_file: Path, base_url: str) -> None:
    master_key = secrets.token_urlsafe(48)
    readonly_key = secrets.token_urlsafe(48)
    new_hashes = (hash_key(master_key), hash_key(readonly_key))

    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT key_hash, client_name, scopes
                FROM c360.api_keys
                WHERE is_active = TRUE
                FOR UPDATE;
                """
            )
            active_rows = cur.fetchall()
            if len(active_rows) != 2:
                raise RuntimeError(f"Kỳ vọng đúng 2 key active, thực tế {len(active_rows)}")

            clients = {}
            for _key_hash, client_name, scopes in active_rows:
                scope_set = set(scopes)
                if "ALL" in scope_set:
                    clients["master"] = (client_name, list(scopes))
                elif scope_set == READONLY_SCOPES:
                    clients["readonly"] = (client_name, list(scopes))
            if set(clients) != {"master", "readonly"}:
                raise RuntimeError("Không nhận diện được đúng master/readonly client theo scope")

            rotation_label = "Rotated securely on 2026-11-13"
            cur.execute(
                """
                INSERT INTO c360.api_keys (
                    key_hash, client_name, scopes, is_active, description
                ) VALUES (%s, %s, %s, TRUE, %s), (%s, %s, %s, TRUE, %s);
                """,
                (
                    new_hashes[0],
                    clients["master"][0],
                    clients["master"][1],
                    rotation_label,
                    new_hashes[1],
                    clients["readonly"][0],
                    clients["readonly"][1],
                    rotation_label,
                ),
            )

    try:
        write_secret_file(secret_file, master_key, readonly_key)
        verify_scopes(base_url, master_key, readonly_key)
    except Exception:
        with connect_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM c360.api_keys WHERE key_hash = ANY(%s);",
                    (list(new_hashes),),
                )
        if secret_file.exists():
            secret_file.unlink()
        raise

    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE c360.api_keys
                SET is_active = FALSE
                WHERE is_active = TRUE
                  AND NOT (key_hash = ANY(%s));
                """,
                (list(new_hashes),),
            )
            disabled_count = cur.rowcount
            cur.execute(
                "SELECT count(*) FROM c360.api_keys WHERE is_active = TRUE;"
            )
            active_count = cur.fetchone()[0]
            if disabled_count != 2 or active_count != 2:
                raise RuntimeError(
                    f"Trạng thái chốt không hợp lệ: disabled={disabled_count}, active={active_count}"
                )

    print(
        "API_KEY_ROTATION=PREPARED|new_scope_checks=7/7|"
        f"old_disabled={disabled_count}|active_keys={active_count}|"
        f"secret_file={secret_file}|mode={oct(secret_file.stat().st_mode & 0o777)}"
    )


def verify_only(secret_file: Path, base_url: str) -> None:
    master_key, readonly_key = read_secret_file(secret_file)
    verify_scopes(base_url, master_key, readonly_key)
    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*) FILTER (WHERE is_active) AS active,
                       count(*) FILTER (WHERE NOT is_active) AS inactive
                FROM c360.api_keys;
                """
            )
            active_count, inactive_count = cur.fetchone()
    if active_count != 2 or inactive_count < 2:
        raise RuntimeError(
            f"Số key sau rotation không hợp lệ: active={active_count}, inactive={inactive_count}"
        )
    print(
        "API_KEY_ROTATION=VERIFIED|scope_checks=7/7|"
        f"active_keys={active_count}|inactive_keys={inactive_count}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--secret-file",
        default="/home/azureuser/streaming_pipeline/.api_keys.v2",
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    secret_file = Path(args.secret_file).resolve()
    if args.verify_only:
        verify_only(secret_file, args.base_url)
    else:
        rotate(secret_file, args.base_url)


if __name__ == "__main__":
    main()
