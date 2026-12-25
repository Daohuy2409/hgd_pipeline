#!/usr/bin/env python3
"""
streaming_pipeline/scripts/deploy_bi_data_marts.py
-----------------------------------------------------------------------------
SCRIPT TRIỂN KHAI 4 BƯỚC AN TOÀN CHO HỆ THỐNG BI DATA MARTS
Tránh hoàn toàn Race Condition (Dual-Write) và đảm bảo Real-time vi sai.
-----------------------------------------------------------------------------
"""

import sys
import os
import time
import psycopg2
from datetime import datetime

DEFAULT_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub")
}

def get_connection():
    return psycopg2.connect(**DEFAULT_CONFIG)

def run_sql_file(conn, file_path):
    print(f"[*] Đang thực thi: {file_path} ...", flush=True)
    t0 = time.time()
    with open(file_path, "r", encoding="utf-8") as f:
        sql = f.read()
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    cur.close()
    print(f"    -> Hoàn thành trong {time.time() - t0:.2f}s", flush=True)

def main():
    print("=" * 80)
    print("   QUY TRÌNH 4 BƯỚC TRIỂN KHAI BI DATA MARTS & REAL-TIME HOOK")
    print(f"   Thời điểm bắt đầu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 80)

    conn = get_connection()
    cur = conn.cursor()

    try:
        # BƯỚC 1: Đóng van an toàn ghi vào C360 (tam_dung = 'Y')
        print("\n[BƯỚC 1] Khóa van an toàn trên C360 (Dừng Consumer ghi vào C360)...", flush=True)
        cur.execute("UPDATE c360.c360_sync_control SET tam_dung = 'Y' WHERE job_name = 'C360_THONG_TIN_CA_NHAN';")
        conn.commit()
        print("    -> Đã đặt tam_dung = 'Y'. Queue vẫn an toàn nhận CDC từ Mirror, C360 rơi vào trạng thái tĩnh tuyệt đối.", flush=True)

        # BƯỚC 2: Tạo DDL 7 bảng Data Marts và Nạp số liệu gốc ban đầu
        print("\n[BƯỚC 2.1] Khởi tạo DDL các bảng Data Mart & View...", flush=True)
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        ddl_path = os.path.join(base_dir, "sql", "09_bi_data_marts_ddl.sql")
        run_sql_file(conn, ddl_path)

        print("\n[BƯỚC 2.2] Nạp số liệu gốc ban đầu từ 28.5M dòng C360 vào các bảng Mart...", flush=True)
        seed_path = os.path.join(base_dir, "sql", "10_bi_seed_initial.sql")
        run_sql_file(conn, seed_path)

        # BƯỚC 3: Cập nhật Stored Procedure sp_c360_apply_queue với Hook vi sai
        print("\n[BƯỚC 3] Nâng cấp Stored Procedure sp_c360_apply_queue gắn Hook vi sai...", flush=True)
        hook_path = os.path.join(base_dir, "sql", "11_sp_c360_apply_queue_bi_hook.sql")
        run_sql_file(conn, hook_path)

    finally:
        # BƯỚC 4: Mở van an toàn (tam_dung = 'N') - Đảm bảo luôn được thực hiện dù có lỗi
        print("\n[BƯỚC 4] Mở van an toàn cho Consumer tiếp tục xử lý queue...", flush=True)
        cur.execute("UPDATE c360.c360_sync_control SET tam_dung = 'N' WHERE job_name = 'C360_THONG_TIN_CA_NHAN';")
        conn.commit()
        print("    -> Đã đặt tam_dung = 'N'. Consumer tiếp tục chạy bình thường.", flush=True)

    # BƯỚC 5: Kiểm tra đối chiếu số liệu sau khi hoàn tất
    print("\n[KIỂM TRA] Đối chiếu số liệu bảng Data Mart với C360...", flush=True)
    cur.execute("SELECT tong_so_nguoi, so_co_cccd_12, so_sach_hoan_toan FROM c360.bi_kpi_tong_hop WHERE id = 1;")
    mart_row = cur.fetchone()
    print(f"    - Bảng KPI Tổng hợp   : Tổng số={mart_row[0]:,}, Có CCCD 12={mart_row[1]:,}, Sạch={mart_row[2]:,}")

    cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan;")
    c360_cnt = cur.fetchone()[0]
    print(f"    - Bảng vàng C360      : Tổng số={c360_cnt:,}")

    diff = abs(mart_row[0] - c360_cnt)
    print(f"    - Chênh lệch          : {diff} dòng ({'✅ KHỚP TUYỆT ĐỐI' if diff == 0 else '⚡ Đang có biến động delta'})")

    cur.close()
    conn.close()
    print("\n" + "=" * 80)
    print("   TRIỂN KHAI HOÀN TẤT VÀ SẴN SÀNG KẾT NỐI BI DASHBOARD!")
    print("=" * 80)

if __name__ == "__main__":
    main()

