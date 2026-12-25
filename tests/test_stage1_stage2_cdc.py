#!/usr/bin/env python3
"""
streaming_pipeline/tests/test_stage1_stage2_cdc.py
-----------------------------------------------------------------------------
BỘ TEST CHỨC NĂNG & CHỊU LỖI CHO CHẶNG 1 & CHẶNG 2:
Nguồn (vss) -> Kafka CDC (Debezium Source/Sink) -> Vùng đệm (mirror)
-----------------------------------------------------------------------------
"""

import os
import time
import psycopg2
import requests
from datetime import datetime

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub"),
}
CONNECT_URL = "http://localhost:8083"

def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    return conn

# =============================================================================
# 1. TEST CHỨC NĂNG (FUNCTIONAL TESTS)
# =============================================================================

def test_1_1_insert_sync():
    """Test 1.1: Insert 1 nhân khẩu mới ở nguồn vss -> Kiểm tra CDC đồng bộ sang mirror."""
    print("\n--- [TEST 1.1] Kiểm tra đồng bộ sự kiện INSERT ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_CD_001"
    test_hogd = "TEST_HO_001"

    try:
        # Dọn sạch dữ liệu test cũ nếu có
        cur.execute("DELETE FROM vss.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        time.sleep(2)

        # Insert bản ghi mới vào nguồn vss
        cur.execute("""
            INSERT INTO vss.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, %s, 'Nguyen Van Test CDC', '1', 19900101, '001090000001', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (test_macd, test_hogd))
        print(f"[*] Đã INSERT công dân '{test_macd}' vào nguồn vss.vss_ho_gd_nhankhau.")

        # Đợi tối đa 15s để CDC Debezium đồng bộ sang mirror
        synced = False
        for _ in range(15):
            cur.execute("SELECT ho_ten FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s AND ma_ho_gd = %s;", (test_macd, test_hogd))
            row = cur.fetchone()
            if row:
                print(f"[+] PASS: Mirror đã nhận được bản ghi mới: ho_ten = '{row[0]}'")
                synced = True
                break
            time.sleep(1)

        assert synced, "TIMEOUT: Sau 15s mirror vẫn chưa nhận được bản ghi INSERT từ CDC!"
    finally:
        cur.close()
        conn.close()

def test_1_2_update_sync():
    """Test 1.2: Update thông tin ở nguồn vss -> Kiểm tra mirror được cập nhật."""
    print("\n--- [TEST 1.2] Kiểm tra đồng bộ sự kiện UPDATE ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_CD_001"
    test_hogd = "TEST_HO_001"
    new_name = "Nguyen Van Test Updated"

    try:
        cur.execute("""
            UPDATE vss.vss_ho_gd_nhankhau 
            SET ho_ten = %s, modify_date = NOW() 
            WHERE ma_cd = %s AND ma_ho_gd = %s;
        """, (new_name, test_macd, test_hogd))
        print(f"[*] Đã UPDATE họ tên thành '{new_name}' ở nguồn vss.")

        synced = False
        for _ in range(15):
            cur.execute("SELECT ho_ten FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s AND ma_ho_gd = %s;", (test_macd, test_hogd))
            row = cur.fetchone()
            if row and row[0] == new_name:
                print(f"[+] PASS: Mirror đã cập nhật thành công: ho_ten = '{row[0]}'")
                synced = True
                break
            time.sleep(1)

        assert synced, "TIMEOUT: Mirror chưa nhận được thông tin UPDATE từ CDC!"
    finally:
        cur.close()
        conn.close()

def test_1_3_delete_sync():
    """Test 1.3: Delete ở nguồn vss -> Kiểm tra Debezium tombstone xóa đúng dòng ở mirror."""
    print("\n--- [TEST 1.3] Kiểm tra đồng bộ sự kiện DELETE (Tombstone) ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_CD_001"
    test_hogd = "TEST_HO_001"

    try:
        cur.execute("DELETE FROM vss.vss_ho_gd_nhankhau WHERE ma_cd = %s AND ma_ho_gd = %s;", (test_macd, test_hogd))
        print(f"[*] Đã DELETE bản ghi '{test_macd}' ở nguồn vss.")

        deleted = False
        for _ in range(15):
            cur.execute("SELECT count(*) FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s AND ma_ho_gd = %s;", (test_macd, test_hogd))
            cnt = cur.fetchone()[0]
            if cnt == 0:
                print("[+] PASS: Bản ghi đã bị xóa sạch khỏi bảng mirror!")
                deleted = True
                break
            time.sleep(1)

        assert deleted, "TIMEOUT: Sau 15s mirror vẫn chưa xóa bản ghi theo nguồn!"
    finally:
        cur.close()
        conn.close()

# =============================================================================
# 2. TEST KHẢ NĂNG CHỊU LỖI (FAULT TOLERANCE / CHAOS TESTS)
# =============================================================================

def test_1_4_kafka_sink_pause_and_resume():
    """Test 1.4: Tạm dừng Sink Connector -> Nguồn sinh biến động dồn vào Kafka -> Bật lại Connector -> Lag về 0."""
    print("\n--- [TEST 1.4] Kiểm tra khả năng chịu lỗi khi Kafka Sink bị gián đoạn ---")
    conn = get_conn()
    cur = conn.cursor()
    sink_name = "mirror-sink-connector"
    test_macd = "TEST_CD_CHAOS_01"
    test_hogd = "TEST_HO_CHAOS_01"

    try:
        # 1. Tạm dừng Connector
        print(f"[*] Tạm dừng connector '{sink_name}'...")
        r = requests.put(f"{CONNECT_URL}/connectors/{sink_name}/pause")
        assert r.status_code in (200, 202), f"Không thể tạm dừng connector: {r.text}"
        time.sleep(3)

        # 2. Nguồn sinh thêm bản ghi khi Sink đang bị tắt
        cur.execute("""
            INSERT INTO vss.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, %s, 'Chaos Test Citizen', '1', 19850505, '001085000001', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (test_macd, test_hogd))
        print("[*] Đã ghi biến động vào nguồn trong lúc Kafka Sink đang TẮT.")

        # Kiểm tra mirror chưa có dữ liệu vì sink đang pause
        cur.execute("SELECT count(*) FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 0, "LỖI: Mirror không được nhận dữ liệu khi Sink đang Pause!"

        # 3. Phục hồi lại Connector
        print(f"[*] Bật lại (Resume) connector '{sink_name}'...")
        r = requests.put(f"{CONNECT_URL}/connectors/{sink_name}/resume")
        assert r.status_code in (200, 202), f"Không thể resume connector: {r.text}"

        # 4. Kiểm tra dữ liệu tích tụ trong Kafka được xả hết vào mirror
        recovered = False
        for _ in range(20):
            cur.execute("SELECT ho_ten FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
            row = cur.fetchone()
            if row:
                print(f"[+] PASS: Sau khi resume, Mirror đã nạp đủ dữ liệu dồn ứ: ho_ten = '{row[0]}'")
                recovered = True
                break
            time.sleep(1)

        assert recovered, "TIMEOUT: Sau khi resume, mirror không nhận được dữ liệu tồn đọng trong Kafka!"
    finally:
        # Dọn dẹp
        cur.execute("DELETE FROM vss.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        cur.close()
        conn.close()

def test_1_5_replication_slot_health():
    """Test 1.5: Kiểm tra sức khỏe PostgreSQL Replication Slot (không bị unreserved / inactive)."""
    print("\n--- [TEST 1.5] Kiểm tra Replication Slot 'debezium_nhankhau_slot' ---")
    conn = get_conn()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT slot_name, plugin, slot_type, active, restart_lsn, confirmed_flush_lsn
            FROM pg_replication_slots 
            WHERE slot_name = 'debezium_nhankhau_slot';
        """)
        slot = cur.fetchone()
        assert slot is not None, "LỖI: Replication slot 'debezium_nhankhau_slot' không tồn tại!"
        print(f"  - Slot Name           : {slot[0]}")
        print(f"  - Plugin              : {slot[1]}")
        print(f"  - Active Status       : {slot[3]} (True = Debezium đang gắn kết trực tiếp)")
        print(f"  - Restart LSN         : {slot[4]}")
        print(f"  - Confirmed Flush LSN : {slot[5]}")
        assert slot[3] is True, "CẢNH BÁO: Replication slot đang không active (Debezium bị mất kết nối)!"
        print("[+] PASS: Replication Slot đang hoạt động hoàn hảo và bảo toàn WAL.")
    finally:
        cur.close()
        conn.close()

def run_all():
    print("=" * 80)
    print("BẮT ĐẦU CHẠY BỘ TEST CHẶNG 1 & CHẶNG 2: CDC VSS -> MIRROR")
    print("=" * 80)
    test_1_1_insert_sync()
    test_1_2_update_sync()
    test_1_3_delete_sync()
    test_1_4_kafka_sink_pause_and_resume()
    test_1_5_replication_slot_health()
    print("\n[+] TẤT CẢ 5 BÀI TEST CHẶNG 1 & 2 ĐÃ PASS THÀNH CÔNG!")

if __name__ == "__main__":
    run_all()

