#!/usr/bin/env python3
"""
streaming_pipeline/scripts/07_c360_queue_consumer.py
-----------------------------------------------------------------------------
DAEMON ĐỒNG BỘ NEAR REAL-TIME C360 (CHẠY 1 PHÚT/LẦN)
- Gọi Stored Procedure c360.sp_c360_apply_queue(p_batch_size)
- Tự động tiêu thụ hàng đợi c360.c360_change_queue
- Ghi log theo dõi tiến độ cập nhật vào c360.thong_tin_ca_nhan
-----------------------------------------------------------------------------
"""

import os
import time
import argparse
import psycopg2
from datetime import datetime

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub"),
}

def run_consumer(interval_sec=60, batch_size=5000):
    print("=" * 80)
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] KHỞI ĐỘNG C360 NEAR REAL-TIME QUEUE CONSUMER")
    print(f"[*] Chu kỳ: {interval_sec} giây | Kích thước batch tối đa: {batch_size} events")
    print("=" * 80)

    while True:
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            conn.autocommit = True
            cur = conn.cursor()

            # Gọi Procedure xử lý queue
            cur.execute("CALL c360.sp_c360_apply_queue(%s);", (batch_size,))

            # Lấy bản ghi log mới nhất
            cur.execute("""
                SELECT id, bat_dau, ket_thuc, id_cat, so_khoa, so_merge, so_xoa, thoi_gian_ms 
                FROM c360.c360_sync_log 
                ORDER BY id DESC 
                LIMIT 1;
            """)
            log_row = cur.fetchone()

            if log_row:
                log_id, start_ts, end_ts, id_cat, keys, merges, deletes, dur_ms = log_row
                print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Batch #{log_id}: "
                      f"Khóa xử lý: {keys} | Upsert: {merges} | Xóa: {deletes} | Thời gian: {dur_ms:.1f} ms")

            cur.close()
            conn.close()
        except Exception as e:
            print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [LỖI]: {e}")

        time.sleep(interval_sec)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="C360 Near Real-time Queue Consumer Daemon")
    parser.add_argument("--interval", type=int, default=30, help="Chu kỳ lặp (giây), mặc định 30s")
    parser.add_argument("--batch-size", type=int, default=5000, help="Số bản ghi tối đa mỗi batch")
    args = parser.parse_args()

    run_consumer(interval_sec=args.interval, batch_size=args.batch_size)

