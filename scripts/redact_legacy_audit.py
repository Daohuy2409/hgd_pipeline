#!/usr/bin/env python3
"""Khử PII vĩnh viễn trong audit lịch sử, giữ metric/status phục vụ vận hành."""

import os

import psycopg2


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


def main() -> None:
    with psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "vss_admin"),
        password=required_env("DB_PASS"),
        dbname=os.getenv("DB_NAME", "datahub"),
        application_name="c360_audit_redaction",
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*) AS total,
                       count(*) FILTER (
                           WHERE NOT (params @> '{"_redacted": true}'::jsonb)
                       ) AS legacy_raw
                FROM c360.api_audit_log;
                """
            )
            total, legacy_raw = cur.fetchone()

            cur.execute(
                """
                UPDATE c360.api_audit_log
                SET endpoint = '/api/v1/ca-nhan/{ma}'
                WHERE endpoint ~ '^/api/v1/ca-nhan/[^/]+$'
                  AND endpoint NOT IN (
                      '/api/v1/ca-nhan/tra-cuu-lo',
                      '/api/v1/ca-nhan/tim-kiem',
                      '/api/v1/ca-nhan/thay-doi'
                  );
                """
            )
            endpoint_rows = cur.rowcount

            cur.execute(
                """
                UPDATE c360.api_audit_log
                SET params = jsonb_build_object(
                    '_redacted', true,
                    'legacy_redacted', true
                )
                WHERE NOT (params @> '{"_redacted": true}'::jsonb);
                """
            )
            params_rows = cur.rowcount

            cur.execute(
                """
                UPDATE c360.api_audit_log
                SET client_ip = CASE
                    WHEN client_ip ~ '^([0-9]{1,3}\\.){3}[0-9]{1,3}$'
                        THEN regexp_replace(client_ip, '[0-9]+$', '0')
                    ELSE 'unknown'
                END
                WHERE client_ip IS DISTINCT FROM 'unknown';
                """
            )
            ip_rows = cur.rowcount

            cur.execute(
                """
                SELECT count(*)
                FROM c360.api_audit_log
                WHERE NOT (params @> '{"_redacted": true}'::jsonb);
                """
            )
            remaining_raw = cur.fetchone()[0]
            if remaining_raw != 0:
                raise RuntimeError(f"Còn {remaining_raw} audit row chưa được redaction")

    print(
        "AUDIT_REDACTION=OK|"
        f"total={total}|legacy_before={legacy_raw}|"
        f"endpoint_rows={endpoint_rows}|params_rows={params_rows}|ip_rows={ip_rows}|"
        "remaining_raw=0"
    )


if __name__ == "__main__":
    main()
