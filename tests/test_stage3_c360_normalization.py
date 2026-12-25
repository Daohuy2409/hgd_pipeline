#!/usr/bin/env python3
"""
streaming_pipeline/tests/test_stage3_c360_normalization.py
-----------------------------------------------------------------------------
BỘ TEST CHỨC NĂNG & CHỊU LỖI CHO CHẶNG 3:
Mirror (mirror) -> Chuẩn hóa & Khử trùng -> Bảng vàng (c360) & Near Real-time Queue
-----------------------------------------------------------------------------
"""

import os
import time
import psycopg2
from datetime import datetime

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub"),
}

def get_conn():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True
    return conn

def trigger_c360_queue_drain():
    """Kích hoạt thủ tục apply queue để tiêu thụ hàng đợi ngay lập tức cho bài test."""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("CALL c360.sp_c360_apply_queue(5000);")
    cur.close()
    conn.close()

# =============================================================================
# 1. TEST CHỨC NĂNG KHỬ TRÙNG & CHUẨN HÓA (FUNCTIONAL TESTS)
# =============================================================================

def test_3_1_deduplication_multi_household():
    """Test 3.1: 1 công dân ở 2 hộ khác nhau -> C360 chỉ giữ 1 bản ghi có modify_date mới nhất."""
    print("\n--- [TEST 3.1] Khử trùng công dân ở nhiều hộ gia đình ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_MULTI_HO_01"

    try:
        # Xóa dữ liệu cũ
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        cur.execute("DELETE FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))

        # Chèn dòng 1: Hộ cũ (2025-01-01)
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_CU_01', 'Nguyen Van Multi', '1', 19920202, '001092000001', '01TTT', '00004', 'GD', 2, '2025-01-01 10:00:00'
            );
        """, (test_macd,))

        # Chèn dòng 2: Hộ mới (2026-05-01)
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_MOI_02', 'Nguyen Van Multi', '1', 19920202, '001092000001', '01TTT', '00004', 'GD', 2, '2026-05-01 10:00:00'
            );
        """, (test_macd,))

        # Chạy apply queue
        trigger_c360_queue_drain()

        # Kiểm tra bảng vàng C360
        cur.execute("SELECT count(*), ma_ho_gd_moi_nhat FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s GROUP BY ma_ho_gd_moi_nhat;", (test_macd,))
        rows = cur.fetchall()
        assert len(rows) == 1, f"LỖI: C360 phải có duy nhất 1 dòng, nhưng tìm thấy {len(rows)} dòng!"
        cnt, ho_moi_nhat = rows[0]
        assert cnt == 1 and ho_moi_nhat == 'HO_MOI_02', f"LỖI: Hộ mới nhất phải là 'HO_MOI_02', thực tế là '{ho_moi_nhat}'!"
        print(f"[+] PASS: C360 chỉ lưu 1 dòng duy nhất với mã hộ mới nhất: '{ho_moi_nhat}'")
    finally:
        cur.close()
        conn.close()

def test_3_2_household_rollback():
    """Test 3.2: Xóa hộ mới nhất -> C360 tự động LÙI HỘ về hộ cũ còn lại."""
    print("\n--- [TEST 3.2] Kiểm tra cơ chế Lùi Hộ (Rollback) khi hộ mới bị xóa ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_MULTI_HO_01"

    try:
        # Xóa hộ mới nhất 'HO_MOI_02' ở mirror
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s AND ma_ho_gd = 'HO_MOI_02';", (test_macd,))
        print("[*] Đã xóa hộ mới nhất 'HO_MOI_02' ở mirror.")

        # Chạy apply queue
        trigger_c360_queue_drain()

        # Kiểm tra C360 xem đã tự động lùi về 'HO_CU_01' chưa
        cur.execute("SELECT ma_ho_gd_moi_nhat, modify_date_moi_nhat FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        row = cur.fetchone()
        assert row is not None, "LỖI: Bản ghi đã bị xóa mất khỏi C360 thay vì lùi về hộ cũ!"
        assert row[0] == 'HO_CU_01', f"LỖI: C360 chưa lùi về 'HO_CU_01', hiện tại là '{row[0]}'"
        print(f"[+] PASS: C360 tự động lùi về hộ cũ '{row[0]}' với modify_date = {row[1]}")
    finally:
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

def test_3_3_change_citizen_id():
    """Test 3.3: Đổi mã công dân (UPDATE ma_cd) -> C360 xóa mã cũ và thêm mã mới."""
    print("\n--- [TEST 3.3] Kiểm tra nghiệp vụ Đổi Mã Công Dân (UPDATE ma_cd) ---")
    conn = get_conn()
    cur = conn.cursor()
    old_macd = "TEST_OLD_CD_99"
    new_macd = "TEST_NEW_CD_99"

    try:
        # Tạo mã cũ ở mirror
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_TEST_99', 'Tran Thi Doi Ma', '2', 19950505, '001195000099', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (old_macd,))
        trigger_c360_queue_drain()

        # Đổi ma_cd ở mirror
        print(f"[*] Thực hiện đổi ma_cd từ '{old_macd}' sang '{new_macd}'...")
        cur.execute("""
            UPDATE mirror.vss_ho_gd_nhankhau 
            SET ma_cd = %s, ma_cd_old = %s, modify_date = NOW()
            WHERE ma_cd = %s;
        """, (new_macd, old_macd, old_macd))
        trigger_c360_queue_drain()

        # Kiểm tra mã cũ đã bị xóa khỏi C360 chưa
        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (old_macd,))
        assert cur.fetchone()[0] == 0, f"LỖI: Mã cũ '{old_macd}' vẫn tồn tại trên C360!"

        # Kiểm tra mã mới đã xuất hiện và có ma_cd_old không
        cur.execute("SELECT ma_cd, ma_cd_old FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (new_macd,))
        row = cur.fetchone()
        assert row is not None, f"LỖI: Mã mới '{new_macd}' không tìm thấy trên C360!"
        assert row[1] == old_macd, f"LỖI: ma_cd_old không khớp: {row[1]}"
        print(f"[+] PASS: Mã cũ đã bị xóa sạch, mã mới '{new_macd}' đã được nạp với ma_cd_old = '{row[1]}'")
    finally:
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (new_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

def test_3_4_business_filter_invalidation():
    """Test 3.4: Chuyển trạng thái sang không hợp lệ (typeid='GG' hoặc trang_thai_duyet=4) -> C360 tự xóa."""
    print("\n--- [TEST 3.4] Kiểm tra Bộ Lọc Nghiệp Vụ (Loại bỏ bản ghi không hợp lệ) ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_INVALID_CD_01"

    try:
        # Chèn công dân hợp lệ
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_INV_01', 'Ho So Bi Huy', '1', 19880808, '001088000001', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (test_macd,))
        trigger_c360_queue_drain()

        # Kiểm tra C360 có công dân
        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 1, "LỖI: Công dân hợp lệ ban đầu phải có trên C360!"

        # Chuyển trạng thái duyệt sang 4 (Từ chối/Hủy)
        print("[*] Đổi trạng thái duyệt sang 4 (Từ chối/Hủy)...")
        cur.execute("UPDATE mirror.vss_ho_gd_nhankhau SET trang_thai_duyet = 4, modify_date = NOW() WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()

        # Kiểm tra C360 đã tự động loại bỏ chưa
        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 0, "LỖI: Công dân trạng thái duyệt = 4 phải bị loại bỏ khỏi C360!"
        print("[+] PASS: C360 đã tự động xóa công dân khi hồ sơ bị từ chối/hủy.")

        # Duyệt lại sang trạng thái 2 (Đã duyệt)
        print("[*] Duyệt lại hồ sơ sang trạng thái 2...")
        cur.execute("UPDATE mirror.vss_ho_gd_nhankhau SET trang_thai_duyet = 2, modify_date = NOW() WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()

        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 1, "LỖI: Sau khi duyệt lại, công dân phải xuất hiện lại trên C360!"
        print("[+] PASS: Sau khi duyệt lại, công dân đã tự động xuất hiện trở lại trên C360.")
    finally:
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

def test_3_5_dq_flags_repair_and_ambiguous_commune():
    """Test 3.5: Kiểm tra cờ DQ_FLAGS tự động gỡ khi sửa dữ liệu và xã mơ hồ '00099'."""
    print("\n--- [TEST 3.5] Kiểm tra Cờ Chất Lượng DQ_FLAGS (Gỡ cờ lỗi & Xã mơ hồ 00099) ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_DQ_CD_01"

    try:
        # Tạo công dân có CCCD lỗi (9 số) và xã mơ hồ '00099'
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cmtnd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_DQ_01', 'Test Error Flag', '1', 19930303, '123456789', '01TTT', '00099', 'GD', 2, NOW()
            );
        """, (test_macd,))
        trigger_c360_queue_drain()

        cur.execute("SELECT ma_xa, ma_tinh, dq_flags FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        row = cur.fetchone()
        assert row is not None
        assert row[0] is None, "LỖI: Xã mơ hồ '00099' thì ma_xa phải là NULL!"
        assert row[1] == '001', "LỖI: Xã mơ hồ cùng tỉnh thì phải giữ ma_tinh = '001'!"
        assert 'XA_MO_HO' in row[2], f"LỖI: Cờ phải có XA_MO_HO: {row[2]}"
        assert 'CCCD_THIEU_12_SO' in row[2], f"LỖI: Cờ phải có CCCD_THIEU_12_SO: {row[2]}"
        print(f"[+] PASS: Bắt đúng Xã mơ hồ ('{row[0]}', tỉnh '{row[1]}') và cờ ban đầu: '{row[2]}'")

        # Sửa dữ liệu: Cấp CCCD 12 số hợp lệ
        print("[*] Sửa dữ liệu: Bổ sung CCCD 12 số...")
        cur.execute("""
            UPDATE mirror.vss_ho_gd_nhankhau 
            SET so_cccd = '001093000001', modify_date = NOW() 
            WHERE ma_cd = %s;
        """, (test_macd,))
        trigger_c360_queue_drain()

        cur.execute("SELECT so_dinh_danh, dq_flags FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        row2 = cur.fetchone()
        assert row2[0] == '001093000001', "LỖI: Số định danh chưa cập nhật 12 số!"
        assert 'CCCD_THIEU_12_SO' not in (row2[1] or ''), "LỖI: Cờ CCCD_THIEU_12_SO phải tự động bị gỡ bỏ!"
        print(f"[+] PASS: Cờ CCCD_THIEU_12_SO đã tự động được gỡ bỏ sau khi sửa! DQ_FLAGS còn lại: '{row2[1]}'")
    finally:
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

# =============================================================================
# 2. TEST CHỊU LỖI HÀNG ĐỢI (FAULT TOLERANCE TESTS)
# =============================================================================

def test_3_6_queue_pause_and_resume():
    """Test 3.6: Tạm dừng đồng bộ C360 (tam_dung='Y') -> Queue tích lũy -> Mở lại (tam_dung='N') -> Queue sạch."""
    print("\n--- [TEST 3.6] Kiểm tra Chịu Lỗi: Tạm dừng & Khôi phục hàng đợi C360 ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_PAUSE_CD_01"

    try:
        # 1. Bật cờ tạm dừng
        print("[*] Đặt cờ tam_dung = 'Y' trong c360.c360_sync_control...")
        cur.execute("UPDATE c360.c360_sync_control SET tam_dung = 'Y' WHERE job_name = 'C360_THONG_TIN_CA_NHAN';")

        # 2. Thêm biến động vào mirror
        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_P_01', 'Test Pause Citizen', '1', 19800101, '001080000001', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (test_macd,))

        # Gọi apply queue -> vì tam_dung = 'Y' nên không được xử lý
        trigger_c360_queue_drain()

        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 0, "LỖI: Khi tam_dung = 'Y', C360 không được nạp dữ liệu!"
        print("[+] PASS: Khi tam_dung = 'Y', hàng đợi được giữ nguyên, bảng vàng không bị ghi đè.")

        # 3. Mở lại cờ
        print("[*] Đặt lại cờ tam_dung = 'N' và xả hàng đợi...")
        cur.execute("UPDATE c360.c360_sync_control SET tam_dung = 'N' WHERE job_name = 'C360_THONG_TIN_CA_NHAN';")
        trigger_c360_queue_drain()

        cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 1, "LỖI: Sau khi mở cờ, C360 phải xử lý hết hàng đợi dồn ứ!"
        print("[+] PASS: Sau khi mở lại cờ, toàn bộ hàng đợi đã được tiêu thụ và bảng vàng đã cập nhật.")
    finally:
        cur.execute("UPDATE c360.c360_sync_control SET tam_dung = 'N' WHERE job_name = 'C360_THONG_TIN_CA_NHAN';")
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

def test_3_7_change_log_and_index_structure():
    """Test 3.7: Kiểm tra cấu trúc 4 index, fillfactor = 85 và đồng bộ tự động sang c360.c360_change_log."""
    print("\n--- [TEST 3.7] Kiểm tra Cấu trúc 4 Index, Fillfactor và Bảng c360_change_log ---")
    conn = get_conn()
    cur = conn.cursor()
    test_macd = "TEST_CL_CD_01"

    try:
        # 1. Kiểm tra chính xác 4 index trên c360.thong_tin_ca_nhan
        cur.execute("""
            SELECT indexname FROM pg_indexes 
            WHERE schemaname = 'c360' AND tablename = 'thong_tin_ca_nhan';
        """)
        idx_names = set(r[0] for r in cur.fetchall())
        expected_indexes = {
            "thong_tin_ca_nhan_pkey",
            "ix_c360_ttcn_so_dinh_danh",
            "ix_c360_ttcn_hoten_ngaysinh",
            "ix_c360_ttcn_macd_old"
        }
        assert idx_names == expected_indexes, f"LỖI: Index trên thong_tin_ca_nhan không đúng danh sách mong muốn! Thực tế: {idx_names}"
        print(f"[+] PASS: Đúng chuẩn 4 index trên thong_tin_ca_nhan: {idx_names}")

        # 2. Kiểm tra fillfactor = 85
        cur.execute("""
            SELECT reloptions FROM pg_class 
            WHERE relname = 'thong_tin_ca_nhan' AND relnamespace = 'c360'::regnamespace;
        """)
        opts = cur.fetchone()[0]
        assert opts and 'fillfactor=85' in ''.join(opts), f"LỖI: Fillfactor chưa được set 85! Thực tế: {opts}"
        print(f"[+] PASS: Bảng c360.thong_tin_ca_nhan được cấu hình HOT Update fillfactor=85: {opts}")

        # 3. Kiểm tra tự động ghi vào c360_change_log khi có insert/update
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        cur.execute("DELETE FROM c360.c360_change_log WHERE ma_cd = %s;", (test_macd,))

        cur.execute("""
            INSERT INTO mirror.vss_ho_gd_nhankhau (
                ma_cd, ma_ho_gd, ho_ten, gioi_tinh, ngay_sinh, so_cccd, ma_tinh, ma_xa, typeid, trang_thai_duyet, modify_date
            ) VALUES (
                %s, 'HO_CL_01', 'Test Change Log', '1', 19910101, '001091000001', '01TTT', '00004', 'GD', 2, NOW()
            );
        """, (test_macd,))
        trigger_c360_queue_drain()

        cur.execute("SELECT count(*), max(sync_date) FROM c360.c360_change_log WHERE ma_cd = %s;", (test_macd,))
        row = cur.fetchone()
        assert row[0] == 1, f"LỖI: c360_change_log chưa nhận được bản ghi sau khi insert! Count={row[0]}"
        print(f"[+] PASS: c360_change_log tự động ghi nhận biến động ma_cd='{test_macd}' lúc {row[1]}")

        # 4. Khi bản ghi bị xóa khỏi C360 -> c360_change_log cũng được dọn sạch
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()

        cur.execute("SELECT count(*) FROM c360.c360_change_log WHERE ma_cd = %s;", (test_macd,))
        assert cur.fetchone()[0] == 0, "LỖI: c360_change_log chưa xóa bản ghi sau khi công dân bị loại bỏ!"
        print(f"[+] PASS: c360_change_log tự động dọn sạch khi công dân không còn hợp lệ.")
    finally:
        cur.execute("DELETE FROM mirror.vss_ho_gd_nhankhau WHERE ma_cd = %s;", (test_macd,))
        trigger_c360_queue_drain()
        cur.close()
        conn.close()

def run_all():
    print("=" * 80)
    print("BẮT ĐẦU CHẠY BỘ TEST CHẶNG 3: CHUẨN HÓA, KHỬ TRÙNG & HÀNG ĐỢI C360")
    print("=" * 80)
    test_3_1_deduplication_multi_household()
    test_3_2_household_rollback()
    test_3_3_change_citizen_id()
    test_3_4_business_filter_invalidation()
    test_3_5_dq_flags_repair_and_ambiguous_commune()
    test_3_6_queue_pause_and_resume()
    test_3_7_change_log_and_index_structure()
    print("\n[+] TẤT CẢ 7 BÀI TEST CHẶNG 3 ĐÃ PASS THÀNH CÔNG!")

if __name__ == "__main__":
    run_all()

