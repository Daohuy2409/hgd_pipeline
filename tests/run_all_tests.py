#!/usr/bin/env python3
"""
streaming_pipeline/tests/run_all_tests.py
-----------------------------------------------------------------------------
TRÌNH ĐIỀU PHỐI KIỂM THỬ TOÀN DIỆN HỆ THỐNG DATA PIPELINE C360
Hỗ trợ kiểm thử từng chặng hoặc chạy kiểm thử toàn trình:
  python run_all_tests.py --stage 1  (Chặng 1 & 2: CDC VSS -> Mirror)
  python run_all_tests.py --stage 3  (Chặng 3: Chuẩn hóa, Khử trùng C360 & Queue)
  python run_all_tests.py --stage 4  (Chặng 4: Đối soát 3 tầng & API)
  python run_all_tests.py --all      (Chạy toàn bộ test suites)
-----------------------------------------------------------------------------
"""

import sys
import argparse
import time
from datetime import datetime

import test_stage1_stage2_cdc
import test_stage3_c360_normalization
import test_stage4_recon_and_api

def main():
    parser = argparse.ArgumentParser(description="Master Test Runner for Customer 360 Data Pipeline")
    parser.add_argument("--stage", type=int, choices=[1, 2, 3, 4], help="Chọn chặng cần kiểm thử (1/2, 3, 4)")
    parser.add_argument("--all", action="store_true", help="Chạy toàn bộ các bài kiểm thử của tất cả các chặng")
    args = parser.parse_args()

    start_time = time.time()
    print("=" * 80)
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] KHỞI CHẠY HỆ THỐNG KIỂM THỬ CHỨC NĂNG & CHỊU LỖI C360")
    print("=" * 80)

    stages_to_run = []
    if args.all or not args.stage:
        stages_to_run = [1, 3, 4]
    else:
        stages_to_run = [args.stage]

    for stg in stages_to_run:
        if stg in (1, 2):
            test_stage1_stage2_cdc.run_all()
        elif stg == 3:
            test_stage3_c360_normalization.run_all()
        elif stg == 4:
            test_stage4_recon_and_api.run_all()

    total_time = time.time() - start_time
    print("\n" + "=" * 80)
    print(f"[+] TỔNG KẾT: TẤT CẢ CÁC BÀI TEST ĐÃ HOÀN TẤT TRONG {total_time:.2f} GIÂY.")
    print("=" * 80)

if __name__ == "__main__":
    main()

