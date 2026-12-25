"""Safely deploy updated sp_c360_apply_queue and single-scan resync affected BI Data Marts.

Uses the c360_sync_control.tam_dung valve to pause Near Real-time consumption,
waits for in-flight batches to finish, deploys the updated stored procedure,
runs a single sequential scan over c360.thong_tin_ca_nhan to repopulate
bi_kpi_tong_hop, bi_dia_ban_tinh, and bi_dia_ban_xa, runs ANALYZE on all
7 BI Data Marts, and always restores tam_dung = 'N'.
"""

import os
import sys
import time
from pathlib import Path

import psycopg2

JOB_NAME = "C360_THONG_TIN_CA_NHAN"
BI_MARTS = (
    "c360.bi_kpi_tong_hop",
    "c360.bi_nhom_tuoi_gioi_tinh",
    "c360.bi_dan_toc_thieu_so",
    "c360.bi_dia_ban_tinh",
    "c360.bi_dia_ban_xa",
    "c360.bi_chat_luong_tong_quan",
    "c360.bi_chat_luong_theo_tinh",
)


def get_connection():
    """Open a PostgreSQL connection using explicit keyword arguments."""
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "localhost"),
        port=int(os.getenv("PG_PORT", "5432")),
        user=os.getenv("PG_USER", "vss_admin"),
        password=os.getenv("PG_PASSWORD") or os.environ["DB_PASS"],
        dbname=os.getenv("PG_DB", "datahub"),
    )


def set_pause_flag(flag: str) -> None:
    """Update c360.c360_sync_control.tam_dung in an isolated committed transaction."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE c360.c360_sync_control
                SET tam_dung = %s
                WHERE job_name = %s;
                """,
                (flag, JOB_NAME),
            )
            if cur.rowcount != 1:
                raise RuntimeError(
                    f"Expected 1 row in c360.c360_sync_control for {JOB_NAME}, got {cur.rowcount}"
                )
        conn.commit()


def wait_for_quiescence(timeout_seconds: int = 120) -> None:
    """Wait until no other session is executing sp_c360_apply_queue."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT count(*)
                    FROM pg_stat_activity
                    WHERE state = 'active'
                      AND pid <> pg_backend_pid()
                      AND query ILIKE '%sp_c360_apply_queue%';
                    """
                )
                active_count = cur.fetchone()[0]
        if active_count == 0:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Timed out waiting for active sp_c360_apply_queue jobs (remaining: {active_count})"
            )
        print(f"  Waiting for {active_count} in-flight batch(es) to finish...", flush=True)
        time.sleep(2)


def deploy_stored_procedure(sql_path: Path) -> None:
    """Apply the updated stored procedure SQL file."""
    sql_text = sql_path.read_text(encoding="utf-8")
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql_text)
        conn.commit()


def resync_bi_marts_single_scan() -> dict:
    """Repopulate bi_kpi_tong_hop, bi_dia_ban_tinh, bi_dia_ban_xa via one scan."""
    t0 = time.monotonic()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = 0;")
            cur.execute(
                """
                CREATE TEMP TABLE tmp_resync_agg ON COMMIT DROP AS
                SELECT
                    COALESCE(ma_tinh, '00TTT') AS ma_tinh,
                    MAX(ten_tinh) AS raw_ten_tinh,
                    COALESCE(ma_xa, '00000') AS ma_xa,
                    MAX(ten_xa) AS raw_ten_xa,
                    COUNT(*) AS cnt_total,
                    COUNT(*) FILTER (WHERE ma_tinh_goc IS NOT NULL) AS cnt_tinh_goc,
                    COUNT(*) FILTER (WHERE so_dinh_danh IS NOT NULL) AS cnt_cccd_12,
                    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL) AS cnt_cmnd_9,
                    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL) AS cnt_chua_dd,
                    COUNT(*) FILTER (WHERE ma_dan_toc = '01' OR dm_dan_toc_id_goc = 1) AS cnt_kinh,
                    COUNT(*) FILTER (
                        WHERE ma_dan_toc IS NOT NULL
                          AND ma_dan_toc <> '01'
                          AND COALESCE(dm_dan_toc_id_goc, 0) <> 1
                    ) AS cnt_dtts,
                    COUNT(*) FILTER (
                        WHERE ma_dan_toc IS NULL
                          AND COALESCE(dm_dan_toc_id_goc, 0) <> 1
                    ) AS cnt_dt_chua_xd,
                    COUNT(*) FILTER (WHERE gioi_tinh = '1') AS cnt_nam,
                    COUNT(*) FILTER (WHERE gioi_tinh = '2') AS cnt_nu,
                    COUNT(*) FILTER (WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL) AS cnt_khac,
                    COUNT(*) FILTER (WHERE dq_flags IS NULL OR dq_flags = '') AS cnt_sach,
                    COUNT(*) FILTER (WHERE dq_flags IS NOT NULL AND dq_flags <> '') AS cnt_loi
                FROM c360.thong_tin_ca_nhan
                GROUP BY COALESCE(ma_tinh, '00TTT'), COALESCE(ma_xa, '00000');
                """
            )

            cur.execute(
                "TRUNCATE TABLE c360.bi_kpi_tong_hop, c360.bi_dia_ban_tinh, c360.bi_dia_ban_xa;"
            )

            cur.execute(
                """
                INSERT INTO c360.bi_kpi_tong_hop (
                    id,
                    tong_so_nguoi,
                    so_co_cccd_12,
                    so_chi_co_cmnd_9,
                    so_chua_co_dinh_danh,
                    so_kinh,
                    so_dan_toc_thieu_so,
                    so_dan_toc_chua_xac_dinh,
                    so_nam,
                    so_nu,
                    so_gioi_tinh_khac,
                    so_sach_hoan_toan,
                    so_co_loi,
                    updated_at
                )
                SELECT
                    1,
                    COALESCE(SUM(cnt_total), 0),
                    COALESCE(SUM(cnt_cccd_12), 0),
                    COALESCE(SUM(cnt_cmnd_9), 0),
                    COALESCE(SUM(cnt_chua_dd), 0),
                    COALESCE(SUM(cnt_kinh), 0),
                    COALESCE(SUM(cnt_dtts), 0),
                    COALESCE(SUM(cnt_dt_chua_xd), 0),
                    COALESCE(SUM(cnt_nam), 0),
                    COALESCE(SUM(cnt_nu), 0),
                    COALESCE(SUM(cnt_khac), 0),
                    COALESCE(SUM(cnt_sach), 0),
                    COALESCE(SUM(cnt_loi), 0),
                    NOW()
                FROM tmp_resync_agg;
                """
            )

            cur.execute(
                """
                INSERT INTO c360.bi_dia_ban_tinh (
                    ma_tinh,
                    ten_tinh,
                    so_thuong_tru,
                    so_tinh_goc,
                    so_co_cccd_12,
                    so_chi_cmnd_9,
                    so_chua_co_dd
                )
                SELECT
                    ma_tinh,
                    COALESCE(MAX(raw_ten_tinh), 'Chưa xác định'),
                    COALESCE(SUM(cnt_total), 0),
                    COALESCE(SUM(cnt_tinh_goc), 0),
                    COALESCE(SUM(cnt_cccd_12), 0),
                    COALESCE(SUM(cnt_cmnd_9), 0),
                    COALESCE(SUM(cnt_chua_dd), 0)
                FROM tmp_resync_agg
                GROUP BY ma_tinh;
                """
            )

            cur.execute(
                """
                INSERT INTO c360.bi_dia_ban_xa (
                    ma_tinh,
                    ma_xa,
                    ten_xa,
                    so_cong_dan,
                    so_co_cccd_12
                )
                SELECT
                    ma_tinh,
                    ma_xa,
                    COALESCE(raw_ten_xa, 'Chưa xác định'),
                    cnt_total,
                    cnt_cccd_12
                FROM tmp_resync_agg;
                """
            )

            cur.execute("SELECT tong_so_nguoi, so_kinh, so_dan_toc_thieu_so, so_dan_toc_chua_xac_dinh FROM c360.bi_kpi_tong_hop WHERE id = 1;")
            kpi_row = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(so_thuong_tru), 0) FROM c360.bi_dia_ban_tinh;")
            tinh_stats = cur.fetchone()
            cur.execute("SELECT COUNT(*), COALESCE(SUM(so_cong_dan), 0) FROM c360.bi_dia_ban_xa;")
            xa_stats = cur.fetchone()
        conn.commit()

    return {
        "elapsed_s": round(time.monotonic() - t0, 2),
        "kpi_total": kpi_row[0],
        "kpi_kinh": kpi_row[1],
        "kpi_dtts": kpi_row[2],
        "kpi_dt_chua_xd": kpi_row[3],
        "tinh_rows": tinh_stats[0],
        "tinh_sum": tinh_stats[1],
        "xa_rows": xa_stats[0],
        "xa_sum": xa_stats[1],
    }


def analyze_bi_marts() -> None:
    """Refresh planner statistics on all 7 BI Data Mart tables."""
    conn = get_connection()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for table_name in BI_MARTS:
                cur.execute(f"ANALYZE {table_name};")
    finally:
        conn.close()


def main() -> int:
    sql_path = (
        Path(__file__).resolve().parent.parent / "sql" / "11_sp_c360_apply_queue_bi_hook.sql"
    )
    if not sql_path.is_file():
        print(f"ERROR: SQL file not found: {sql_path}", file=sys.stderr)
        return 1

    print("[1/5] Locking Near Real-time consumer (tam_dung = 'Y')...", flush=True)
    set_pause_flag("Y")
    try:
        print("[2/5] Waiting for in-flight sp_c360_apply_queue execution to finish...", flush=True)
        wait_for_quiescence(timeout_seconds=120)

        print(f"[3/5] Deploying updated stored procedure from {sql_path}...", flush=True)
        deploy_stored_procedure(sql_path)

        print("[4/5] Running single-scan resync for bi_kpi_tong_hop, bi_dia_ban_tinh, bi_dia_ban_xa...", flush=True)
        stats = resync_bi_marts_single_scan()
        print(f"  Resync completed in {stats['elapsed_s']}s: {stats}", flush=True)

        print("[5/5] Running ANALYZE on all 7 BI Data Marts...", flush=True)
        analyze_bi_marts()
    finally:
        print("[Cleanup] Restoring Near Real-time consumer (tam_dung = 'N')...", flush=True)
        set_pause_flag("N")

    print("SUCCESS: BI Data Marts fix deployed and resynced cleanly.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

