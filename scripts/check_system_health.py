#!/usr/bin/env python3
"""
streaming_pipeline/scripts/check_system_health.py
Kiểm tra toàn diện trạng thái hệ thống sau khi bật lại VM:
- PostgreSQL (uptime, replication slots, sync_control, queue, sync_log, BI Marts)
- Debezium Source/Sink Connectors (HTTP 8083)
- Python Daemons (Delta Generator & C360 Queue Consumer)
"""

import json
import os
import subprocess
import urllib.request
import urllib.error
import psycopg2

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub"),
}

def check_debezium():
    print("\n[1] KIỂM TRA KAFKA CONNECT / DEBEZIUM (localhost:8083)")
    try:
        with urllib.request.urlopen("http://localhost:8083/connectors", timeout=5) as resp:
            connectors = json.loads(resp.read().decode("utf-8"))
        print(f"    - Connectors tìm thấy ({len(connectors)}): {connectors}")
        for name in connectors:
            try:
                with urllib.request.urlopen(f"http://localhost:8083/connectors/{name}/status", timeout=5) as sresp:
                    st = json.loads(sresp.read().decode("utf-8"))
                conn_state = st.get("connector", {}).get("state")
                tasks = st.get("tasks", [])
                task_states = [(t.get("id"), t.get("state"), t.get("trace", "")[:120]) for t in tasks]
                print(f"    - [{name}] Connector={conn_state} | Tasks={[(t[0], t[1]) for t in task_states]}")
                for t in task_states:
                    if t[1] != "RUNNING":
                        print(f"      [!] Task {t[0]} trace: {t[2]}")
            except Exception as e:
                print(f"    - [{name}] Lỗi đọc status: {e}")
    except Exception as e:
        print(f"    [!] Kafka Connect chưa sẵn sàng: {e}")

def check_postgres():
    print("\n[2] KIỂM TRA POSTGRESQL & PIPELINE STATE")
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()

        cur.execute("SELECT now() - pg_postmaster_start_time();")
        pg_up = cur.fetchone()[0]
        print(f"    - Postgres Uptime: {pg_up}")

        # Replication slots
        cur.execute("""
            SELECT slot_name, active, active_pid,
                   pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_lag
            FROM pg_replication_slots;
        """)
        slots = cur.fetchall()
        print("    - Replication Slots:")
        for s in slots:
            print(f"      * {s[0]}: active={s[1]}, pid={s[2]}, wal_lag={s[3]}")

        # Sync control
        cur.execute("""
            SELECT job_name, tam_dung, lan_chay_cuoi, id_da_xu_ly, ghi_chu
            FROM c360.c360_sync_control;
        """)
        print("    - Sync Control:")
        for r in cur.fetchall():
            print(f"      * {r[0]}: tam_dung={r[1]}, lan_chay_cuoi={r[2]}, id_da_xu_ly={r[3]} | {r[4]}")

        # Queue backlog
        cur.execute("SELECT count(*), min(thoi_diem), max(thoi_diem) FROM c360.c360_change_queue;")
        q = cur.fetchone()
        print(f"    - Queue chờ xử lý (c360_change_queue): {q[0]:,} dòng (từ {q[1]} đến {q[2]})")

        # Sync log (latest 5)
        cur.execute("""
            SELECT id, bat_dau, so_khoa, so_merge, so_xoa, thoi_gian_ms, loi
            FROM c360.c360_sync_log
            ORDER BY id DESC
            LIMIT 5;
        """)
        print("    - 5 mẻ C360 Near Real-time gần nhất:")
        for r in cur.fetchall():
            status = "OK" if r[6] is None else f"ERR: {r[6][:80]}"
            print(f"      * Batch #{r[0]} ({r[1]}): Khoa={r[2]}, Merge={r[3]}, Xoa={r[4]}, Time={r[5]}ms [{status}]")

        # BI Data Marts quick summary
        cur.execute("""
            SELECT tong_so_nguoi, so_co_cccd_12, so_sach_hoan_toan, so_co_loi, updated_at
            FROM c360.bi_kpi_tong_hop
            WHERE id = 1;
        """)
        kpi = cur.fetchone()
        if kpi:
            print(f"    - BI KPI Mart: Tổng={kpi[0]:,}, CCCD12={kpi[1]:,}, Sạch={kpi[2]:,}, Lỗi={kpi[3]:,}, Updated={kpi[4]}")
        else:
            print("    [!] BI KPI Mart trống!")

        # Row counts estimate from pg_class (survives stats collector reset)
        cur.execute("""
            SELECT n.nspname, c.relname, c.reltuples::bigint
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname IN ('vss', 'mirror', 'c360') AND c.relkind IN ('r', 'p')
            ORDER BY n.nspname, c.relname;
        """)
        print("    - Thống kê ước lượng số dòng (pg_class.reltuples):")
        for r in cur.fetchall():
            if r[1].startswith("bi_") or r[1] in ("vss_ho_gd_nhankhau", "thong_tin_ca_nhan", "c360_change_log"):
                print(f"      * {r[0]}.{r[1]:<28}: ~{r[2]:,} rows")

        # Check end-to-end freshness via indexed / log tables (O(1) instantaneous)
        cur.execute("SELECT max(sync_date) FROM c360.c360_change_log;")
        max_c360 = cur.fetchone()[0]
        cur.execute("SELECT sum(so_thuong_tru) FROM c360.bi_dia_ban_tinh;")
        sum_tinh = cur.fetchone()[0]
        cur.execute("SELECT sum(tong_so) FROM c360.bi_nhom_tuoi_gioi_tinh;")
        sum_tuoi = cur.fetchone()[0]
        print(f"    - Độ tươi & Nhất quán nội bộ BI Marts:")
        print(f"      * C360 Change Log (max sync_date): {max_c360}")
        if kpi:
            print(f"      * BI KPI Mart (updated_at)       : {kpi[4]}")
            print(f"      * Đối chiếu nội bộ BI Marts      : KPI={kpi[0]:,} | Tổng Tỉnh={sum_tinh:,} | Tổng Tuổi={sum_tuoi:,}")

        cur.close()
        conn.close()
    except Exception as e:
        print(f"    [!] Lỗi kết nối Postgres: {e}")

def check_processes():
    print("\n[3] KIỂM TRA PROCESSES & LOGS")
    cmd = "ps aux | grep -E '02_delta_generator|07_c360_queue_consumer|resume_pipeline' | grep -v grep"
    res = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    lines = res.stdout.strip().splitlines()
    if lines:
        for l in lines:
            print(f"    - {l}")
    else:
        print("    [!] Không thấy process 02_delta_generator / 07_c360_queue_consumer đang chạy!")

    for log_name in ["delta_gen.log", "consumer.log"]:
        path = f"/home/azureuser/streaming_pipeline/scripts/{log_name}"
        print(f"    --- Tail {log_name} ---")
        t = subprocess.run(["tail", "-n", "5", path], capture_output=True, text=True)
        for l in t.stdout.strip().splitlines():
            print(f"      {l}")

if __name__ == "__main__":
    print("=" * 80)
    print("   BÁO CÁO KIỂM TRA SỨC KHỎE HỆ THỐNG C360 PIPELINE")
    print("=" * 80)
    check_debezium()
    check_postgres()
    check_processes()
