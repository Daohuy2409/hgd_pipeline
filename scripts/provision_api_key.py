#!/usr/bin/env python3
"""Cấp hoặc xoay API key C360 mà không ghi plaintext vào source/log."""

import argparse
import hashlib
import os

import psycopg2


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description="Cấp API key C360")
    parser.add_argument("--client-name", required=True)
    parser.add_argument("--scopes", required=True, help="Danh sách phân cách bằng dấu phẩy")
    parser.add_argument("--description", default="")
    args = parser.parse_args()

    plaintext = required_env("C360_API_KEY_PLAINTEXT")
    key_hash = hashlib.sha256(plaintext.encode("utf-8")).hexdigest()
    scopes = [scope.strip() for scope in args.scopes.split(",") if scope.strip()]
    if not scopes:
        raise ValueError("Phải có ít nhất một scope")

    with psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "vss_admin"),
        password=required_env("DB_PASS"),
        dbname=os.getenv("DB_NAME", "datahub"),
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO c360.api_keys (
                    key_hash, client_name, scopes, is_active, description
                ) VALUES (%s, %s, %s, TRUE, %s)
                ON CONFLICT (key_hash) DO UPDATE
                SET client_name = EXCLUDED.client_name,
                    scopes = EXCLUDED.scopes,
                    is_active = TRUE,
                    description = EXCLUDED.description;
                """,
                (key_hash, args.client_name, scopes, args.description),
            )
    print("API key đã được cấp/cập nhật; plaintext không được ghi ra log.")


if __name__ == "__main__":
    main()
