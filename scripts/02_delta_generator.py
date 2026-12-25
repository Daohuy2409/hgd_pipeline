#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
streaming_pipeline/scripts/02_delta_generator.py
Script chạy giả lập biến động dữ liệu nguồn (Change / Delta Generator).
Có 2 chế độ:
  1. Chạy 1 lần (One-shot): Sinh ngay N bản ghi biến động.
     python 02_delta_generator.py --batch-size 5000
  2. Chạy liên tục (Continuous Background Daemon):
     Mỗi N giây tự động gọi procedure sinh biến động (mô phỏng người dùng thật thao tác liên tục trên DB nguồn).
     python 02_delta_generator.py --continuous --interval 15 --batch-size 300
"""

import os
import sys
import time
import argparse
import psycopg2

DB_HOST = os.getenv("DB_HOST", "20.2.252.69")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "datahub")
DB_USER = os.getenv("DB_USER", "vss_admin")
DB_PASS = os.environ["DB_PASS"]


def get_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )


def run_delta_simulation(batch_size=1000):
    conn = get_connection()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            start_t = time.time()
            cur.execute("CALL vss.sp_simulate_source_changes(%s);", (batch_size,))
            elapsed = time.time() - start_t
            for notice in conn.notices:
                print(notice.strip(), flush=True)
            conn.notices.clear()
            print(f"--> Thực thi xong lô {batch_size} biến động trong {elapsed:.2f}s", flush=True)
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Delta Generator - Giả lập biến động DB nguồn")
    parser.add_argument("--batch-size", type=int, default=500, help="Số lượng bản ghi biến động mỗi lô (mặc định: 500)")
    parser.add_argument("--continuous", action="store_true", help="Chạy chế độ nền liên tục theo chu kỳ")
    parser.add_argument("--interval", type=int, default=15, help="Chu kỳ giây giữa các lần chạy liên tục (mặc định: 15s)")
    parser.add_argument("--iterations", type=int, default=0, help="Số lần chạy liên tục (0 = chạy vô tận cho đến khi dừng)")
    args = parser.parse_args()

    print(f"=== KHỞI ĐỘNG DELTA GENERATOR ===", flush=True)
    print(f"Database: {DB_HOST}:{DB_PORT}/{DB_NAME} (User: {DB_USER})", flush=True)
    print(f"Batch size: {args.batch_size} bản ghi/lô", flush=True)

    if not args.continuous:
        print(f"Chế độ: Chạy 1 lần...", flush=True)
        run_delta_simulation(args.batch_size)
        print("Hoàn tất!", flush=True)
    else:
        print(f"Chế độ: Chạy liên tục mỗi {args.interval} giây. Bấm Ctrl+C để dừng.", flush=True)
        count = 0
        try:
            while True:
                count += 1
                print(f"\n--- [Lần {count}] {time.strftime('%Y-%m-%d %H:%M:%S')} ---", flush=True)
                run_delta_simulation(args.batch_size)
                if args.iterations > 0 and count >= args.iterations:
                    print(f"Đã hoàn thành đủ {args.iterations} lần. Kết thúc.", flush=True)
                    break
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nĐã nhận tín hiệu dừng từ người dùng. Kết thúc.", flush=True)


if __name__ == "__main__":
    main()

