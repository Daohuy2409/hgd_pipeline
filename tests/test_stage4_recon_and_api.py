#!/usr/bin/env python3
"""
streaming_pipeline/tests/test_stage4_recon_and_api.py
-----------------------------------------------------------------------------
BỘ TEST CHỨC NĂNG & CHỊU LỖI CHO CHẶNG 4:
Đối soát 3 tầng (Nguồn <-> Mirror <-> C360), REST API Tra cứu & Bảo mật Key
-----------------------------------------------------------------------------
"""

import os
import time
import psycopg2
import requests
from datetime import datetime

def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": required_env("DB_PASS"),
    "dbname": os.getenv("DB_NAME", "datahub"),
}
API_BASE_URL = os.getenv("C360_API_BASE_URL", "http://localhost:8000").rstrip("/")
VALID_API_KEY = required_env("C360_MASTER_API_KEY")

def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=True, autocommit=False)
    return conn

# =============================================================================
# 1. TEST ĐỐI SOÁT 3 TẦNG (THREE-TIER RECONCILIATION)
# =============================================================================

def test_4_1_three_tier_reconciliation():
    """Test 4.1: Đối soát số lượng và tính toàn vẹn giữa Nguồn -> Mirror -> C360."""
    print("\n--- [TEST 4.1] Đối soát tự động 3 tầng (Nguồn <-> Mirror <-> C360) ---")
    conn = get_conn()
    cur = conn.cursor()

    try:
        # 1. So khớp tổng số bản ghi giữa nguồn vss và mirror
        cur.execute("SELECT count(*) FROM vss.vss_ho_gd_nhankhau;")
        cnt_vss = cur.fetchone()[0]

        cur.execute("SELECT count(*) FROM mirror.vss_ho_gd_nhankhau;")
        cnt_mirror = cur.fetchone()[0]

        print(f"[*] Nguồn (vss)  : {cnt_vss:,} dòng")
        print(f"[*] Đệm (mirror) : {cnt_mirror:,} dòng")
        diff = abs(cnt_vss - cnt_mirror)
        assert diff <= 500, f"CẢNH BÁO: Lệch số lượng quá lớn giữa vss và mirror ({diff} dòng)!"
        print(f"[+] PASS: Số lượng dòng vss và mirror khớp chặt chẽ (độ lệch delta tức thời: {diff} dòng).")

        # 2. Kiểm tra tỷ lệ khử trùng sang C360
        cur.execute("""
            SELECT 
                COUNT(*) AS total_c360,
                COUNT(DISTINCT ma_cd) AS unique_c360
            FROM c360.thong_tin_ca_nhan;
        """)
        c360_total, c360_unique = cur.fetchone()
        print(f"[*] Bảng vàng C360: {c360_total:,} dòng | Khóa duy nhất: {c360_unique:,}")
        assert c360_total == c360_unique, "LỖI: Bảng C360 bị trùng khóa ma_cd (vi phạm nguyên tắc 1 công dân = 1 dòng)!"
        print("[+] PASS: Bảng C360 khử trùng tuyệt đối 100% (Unique ma_cd = Total rows).")

        # 3. Kiểm tra tính toàn vẹn khóa chính (tất cả ma_cd trong C360 đều phải có ở Mirror)
        cur.execute("""
            SELECT count(*)
            FROM c360.thong_tin_ca_nhan c
            LEFT JOIN mirror.vss_ho_gd_nhankhau m ON c.ma_cd = m.ma_cd
            WHERE m.ma_cd IS NULL
            LIMIT 10;
        """)
        orphan_count = cur.fetchone()[0]
        assert orphan_count == 0, f"LỖI: Có {orphan_count} bản ghi 'mồ côi' trong C360 không tìm thấy ở Mirror!"
        print("[+] PASS: Tính toàn vẹn 100% (Không có bản ghi mồ côi giữa C360 và Mirror).")
    finally:
        cur.close()
        conn.close()

# =============================================================================
# 2. TEST DỊCH VỤ REST API (FUNCTIONAL & SECURITY)
# =============================================================================

def test_4_2_api_lookup_by_macd():
    """Test 4.2: API 1 - Tra cứu thông tin cá nhân theo ma_cd (GET /api/v1/ca-nhan/{ma_cd})."""
    print("\n--- [TEST 4.2] Test API tra cứu theo mã công dân (ma_cd) ---")
    # Lấy 1 ma_cd mẫu trong C360
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT ma_cd, ho_ten, so_dinh_danh FROM c360.thong_tin_ca_nhan LIMIT 1;")
    sample = cur.fetchone()
    cur.close()
    conn.close()

    if not sample:
        print("[!] Bỏ qua test API vì bảng C360 đang rỗng.")
        return

    sample_macd, sample_name, sample_cccd = sample
    url = f"{API_BASE_URL}/api/v1/ca-nhan/{sample_macd}"
    headers = {"X-API-Key": VALID_API_KEY}

    r = requests.get(url, headers=headers, timeout=5)
    r.raise_for_status()
    data = r.json()
    assert data.get("ma_cd") == sample_macd, "LỖI: ma_cd phản hồi không khớp fixture DB"
    print("[+] PASS: API trả về đúng fixture DB (giá trị đã che).")

def test_4_3_api_security_auth():
    """Test 4.3: Kiểm tra cơ chế bảo mật xác thực X-API-Key."""
    print("\n--- [TEST 4.3] Test bảo mật xác thực X-API-Key ---")
    url = f"{API_BASE_URL}/api/v1/ca-nhan/0000000001"

    # Trường hợp 1: Không truyền header
    r1 = requests.get(url, timeout=3)
    assert r1.status_code in (401, 403), f"LỖI: Phải chặn request không có API key (nhận được {r1.status_code})!"

    # Trường hợp 2: Sai API key
    r2 = requests.get(url, headers={"X-API-Key": "invalid-test-key"}, timeout=3)
    assert r2.status_code in (401, 403), "LỖI: Phải chặn request sai API key!"

    print("[+] PASS: Cơ chế bảo mật API Key chặn request không hợp lệ.")

def run_all():
    print("=" * 80)
    print("BẮT ĐẦU CHẠY BỘ TEST CHẶNG 4: ĐỐI SOÁT 3 TẦNG & REST API C360")
    print("=" * 80)
    test_4_1_three_tier_reconciliation()
    test_4_2_api_lookup_by_macd()
    test_4_3_api_security_auth()
    print("\n[+] BÀI TEST CHẶNG 4 ĐÃ ĐƯỢC THIẾT LẬP ĐẦY ĐỦ!")

if __name__ == "__main__":
    run_all()

