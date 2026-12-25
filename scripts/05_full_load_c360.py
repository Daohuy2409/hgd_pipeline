#!/usr/bin/env python3
"""
streaming_pipeline/scripts/05_full_load_c360.py
-----------------------------------------------------------------------------
JOB FULL LOAD KHỬ TRÙNG & CHUẨN HÓA DỮ LIỆU SANG C360.THONG_TIN_CA_NHAN
- Thực hiện đọc từ mirror.vss_ho_gd_nhankhau
- Lọc nghiệp vụ: typeid NOT IN ('GT','GM','GG','GK') & trang_thai_duyet IN (0, 2)
- Khử trùng 1 người ở nhiều hộ: ROW_NUMBER() OVER (PARTITION BY ma_cd ORDER BY modify_date DESC) = 1
- Phẳng hóa và Map: Địa bàn hành chính (Tỉnh/Xã 2 cấp), Dân tộc, Quốc tịch
- Chuẩn hóa: Họ tên, họ tên không dấu, ngày sinh, CCCD 12 số, SĐT đầu 0
- Bắt lỗi & Gán cờ DQ_FLAGS
- Phân đoạn (Chunking) theo dải B-tree ma_cd để tối ưu hóa bộ nhớ và song song hóa
- Đánh B-Tree Index trên bảng vàng c360.thong_tin_ca_nhan sau khi nạp xong
-----------------------------------------------------------------------------
"""

import os
import time
import sys
import psycopg2
from datetime import datetime

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "user": os.getenv("DB_USER", "vss_admin"),
    "password": os.environ["DB_PASS"],
    "dbname": os.getenv("DB_NAME", "datahub"),
}

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def run_full_load():
    start_time = time.time()
    print("=" * 80)
    print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] BẮT ĐẦU JOB FULL LOAD CHUẨN HÓA C360")
    print("=" * 80)

    conn = get_connection()
    conn.autocommit = True
    cur = conn.cursor()

    # 1. Kiểm tra số lượng bản ghi ban đầu
    cur.execute("SELECT count(*) FROM mirror.vss_ho_gd_nhankhau;")
    total_mirror = cur.fetchone()[0]
    print(f"[*] Tổng số bản ghi nguồn tại mirror.vss_ho_gd_nhankhau: {total_mirror:,} dòng.")

    # 2. Xóa dữ liệu cũ trong c360.thong_tin_ca_nhan (nếu có)
    print("[*] Dọn sạch bảng đích c360.thong_tin_ca_nhan...")
    cur.execute("TRUNCATE TABLE c360.thong_tin_ca_nhan;")

    # 3. Chuẩn bị danh sách các dải ma_cd (31 chunks từ 0000000000 đến 0031000000)
    ranges = []
    chunk_size = 1_000_000
    max_range = 31_000_000
    for i in range(0, max_range, chunk_size):
        low = f"{i:010d}"
        high = f"{i + chunk_size:010d}"
        ranges.append((low, high))

    total_chunks = len(ranges)
    total_inserted = 0

    chunk_sql = """
    WITH ranked AS (
        SELECT n.*,
               ROW_NUMBER() OVER (PARTITION BY n.ma_cd ORDER BY n.modify_date DESC) AS rn
        FROM mirror.vss_ho_gd_nhankhau n
        WHERE n.ma_cd >= %s AND n.ma_cd < %s
          AND (n.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR n.typeid IS NULL)
          AND (n.trang_thai_duyet IN (0, 2) OR n.trang_thai_duyet IS NULL)
    )
    INSERT INTO c360.thong_tin_ca_nhan (
        ma_cd, ma_cd_old, so_dinh_danh,
        ho_ten, ho_ten_unsigned, gioi_tinh, ngay_sinh,
        noi_sinh, noi_ks, so_giay_ks, xac_thuc_bca,
        phone_number, email_acc,
        ma_tinh, ten_tinh, ma_xa, ten_xa, dia_chi_day_du,
        ma_quoc_tich, ten_quoc_tich, ma_dan_toc, ten_dan_toc,
        ma_ho_gd_moi_nhat, qh_chu_ho, ischu_ho, modify_date_moi_nhat,
        so_cccd_goc, so_cmtnd_goc, ngay_sinh_goc, phone_number_goc,
        ma_tinh_goc, ma_xa_goc, quoc_tich_goc, dm_dan_toc_id_goc,
        dq_flags, sync_date
    )
    SELECT 
        r.ma_cd,
        r.ma_cd_old,
        c360.fn_normalize_so_dinh_danh(r.so_cccd, r.so_cmtnd) AS so_dinh_danh,
        TRIM(REGEXP_REPLACE(r.ho_ten, '\\s+', ' ', 'g')) AS ho_ten,
        UPPER(TRIM(REGEXP_REPLACE(r.ho_ten_unsigned, '\\s+', ' ', 'g'))) AS ho_ten_unsigned,
        r.gioi_tinh,
        c360.fn_validate_ngay_sinh(r.ngay_sinh) AS ngay_sinh,
        r.noi_sinh,
        r.noi_ks,
        r.so_giay_ks,
        r.xac_thuc_bca,
        c360.fn_normalize_phone(r.phone_number) AS phone_number,
        r.email_acc,
        COALESCE(mx.ma_tinh_moi, mt.ma_tinh_moi) AS ma_tinh,
        COALESCE(mt_xa.ten_dbhc_moi, mt.ten_dbhc_moi) AS ten_tinh,
        mx.ma_dbhc_moi AS ma_xa,
        mx.ten_dbhc_moi AS ten_xa,
        r.dia_chi AS dia_chi_day_du,
        mq.ma_quoc_tich,
        mq.ten_quoc_tich,
        md.ma_dan_toc,
        md.ten_dan_toc,
        r.ma_ho_gd AS ma_ho_gd_moi_nhat,
        r.qh_chu_ho,
        r.ischu_ho,
        r.modify_date AS modify_date_moi_nhat,
        r.so_cccd AS so_cccd_goc,
        r.so_cmtnd AS so_cmtnd_goc,
        r.ngay_sinh AS ngay_sinh_goc,
        r.phone_number AS phone_number_goc,
        r.ma_tinh AS ma_tinh_goc,
        r.ma_xa AS ma_xa_goc,
        r.quoc_tich AS quoc_tich_goc,
        r.dm_dan_toc_id AS dm_dan_toc_id_goc,
        NULLIF(ARRAY_TO_STRING(ARRAY[
            CASE WHEN mx.ma_tinh_moi IS NOT NULL AND mt.ma_tinh_moi IS NOT NULL AND mx.ma_tinh_moi <> mt.ma_tinh_moi THEN 'TINH_LECH_XA' END,
            CASE WHEN mx.loai_map = 'MO_HO' THEN 'XA_MO_HO' END,
            CASE WHEN r.ma_xa IS NOT NULL AND mx.ma_dbhc_goc IS NULL THEN 'XA_KHONG_MAP' END,
            CASE WHEN r.ma_tinh IS NOT NULL AND mt.ma_dbhc_goc IS NULL AND mx.ma_tinh_moi IS NULL THEN 'TINH_KHONG_MAP' END,
            CASE WHEN r.ngay_sinh IS NOT NULL AND c360.fn_validate_ngay_sinh(r.ngay_sinh) IS NULL THEN 'NGAY_SINH_LOI' END,
            CASE WHEN r.phone_number IS NOT NULL AND c360.fn_normalize_phone(r.phone_number) IS NULL THEN 'PHONE_LOI' END,
            CASE WHEN c360.fn_normalize_so_dinh_danh(r.so_cccd, r.so_cmtnd) IS NULL THEN 'CCCD_THIEU_12_SO' END,
            CASE WHEN r.quoc_tich IS NOT NULL AND mq.lookup_key IS NULL THEN 'QUOC_TICH_LOI' END,
            CASE WHEN r.dm_dan_toc_id IS NOT NULL AND md.dm_dan_toc_id IS NULL THEN 'DAN_TOC_LOI' END
        ], ';'), '') AS dq_flags,
        clock_timestamp() AS sync_date
    FROM ranked r
    LEFT JOIN c360.c360_map_dbhc mx ON mx.cap_dbhc = 'XA' AND mx.ma_dbhc_goc = r.ma_xa
    LEFT JOIN c360.c360_map_dbhc mt ON mt.cap_dbhc = 'TINH' AND mt.ma_dbhc_goc = r.ma_tinh
    LEFT JOIN c360.c360_map_dbhc mt_xa ON mt_xa.cap_dbhc = 'TINH' AND mt_xa.ma_dbhc_goc = mx.ma_tinh_moi
    LEFT JOIN c360.c360_map_quoc_tich mq ON mq.lookup_key = UPPER(TRIM(r.quoc_tich))
    LEFT JOIN c360.c360_map_dantoc md ON md.dm_dan_toc_id = r.dm_dan_toc_id
    WHERE r.rn = 1;
    """

    print(f"[*] Bắt đầu xử lý {total_chunks} phân đoạn (mỗi chunk ~1,000,000 ma_cd)...")

    for idx, (low, high) in enumerate(ranges, 1):
        c_start = time.time()
        cur.execute(chunk_sql, (low, high))
        inserted = cur.rowcount
        total_inserted += inserted
        c_dur = time.time() - c_start
        rate = inserted / c_dur if c_dur > 0 else 0
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Chunk [{idx:02d}/{total_chunks:02d}] "
              f"Range [{low} -> {high}]: +{inserted:,} rows ({c_dur:.1f}s | {rate:,.0f} rows/s) | "
              f"Tổng lũy kế: {total_inserted:,} công dân.")

    load_duration = time.time() - start_time
    print(f"\n[+] ĐÃ HOÀN TẤT NẠP DỮ LIỆU trong {load_duration/60:.2f} phút. Tổng số: {total_inserted:,} công dân chuẩn hóa.")

    # 4. Đánh B-Tree Indexes phục vụ tra cứu API & BI
    print("\n" + "=" * 80)
    print("[*] TIẾN HÀNH TẠO CÁC B-TREE INDEX TRÊN C360.THONG_TIN_CA_NHAN...")
    print("=" * 80)

    indexes = [
        ("ix_c360_ttcn_so_dinh_danh", "c360.thong_tin_ca_nhan (so_dinh_danh) WHERE so_dinh_danh IS NOT NULL"),
        ("ix_c360_ttcn_hoten_ngaysinh", "c360.thong_tin_ca_nhan (ho_ten_unsigned, ngay_sinh)"),
        ("ix_c360_ttcn_macd_old", "c360.thong_tin_ca_nhan (ma_cd_old) WHERE ma_cd_old IS NOT NULL"),
        ("ix_c360_change_log_cursor", "c360.c360_change_log (sync_date ASC, ma_cd ASC)")
    ]

    for idx_name, idx_def in indexes:
        i_start = time.time()
        print(f"[*] Đang tạo index {idx_name} on {idx_def}...")
        cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {idx_def};")
        i_dur = time.time() - i_start
        print(f"    -> Đã tạo {idx_name} thành công trong {i_dur:.1f}s.")

    # 5. Thống kê kết quả kiểm soát chất lượng (DQ_FLAGS)
    print("\n" + "=" * 80)
    print("[*] THỐNG KÊ CHẤT LƯỢNG DỮ LIỆU (DATA QUALITY FLAGS):")
    print("=" * 80)
    cur.execute("""
        SELECT 
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE dq_flags IS NULL) AS clean_rows,
            COUNT(*) FILTER (WHERE dq_flags IS NOT NULL) AS flagged_rows,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%TINH_LECH_XA%') AS tinh_lech_xa,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%XA_MO_HO%') AS xa_mo_ho,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%XA_KHONG_MAP%') AS xa_khong_map,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%TINH_KHONG_MAP%') AS tinh_khong_map,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%NGAY_SINH_LOI%') AS ngay_sinh_loi,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%PHONE_LOI%') AS phone_loi,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%CCCD_THIEU_12_SO%') AS cccd_thieu_12_so,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%QUOC_TICH_LOI%') AS quoc_tich_loi,
            COUNT(*) FILTER (WHERE dq_flags LIKE '%DAN_TOC_LOI%') AS dan_toc_loi
        FROM c360.thong_tin_ca_nhan;
    """)
    stats = cur.fetchone()
    print(f"  - Tổng số công dân C360       : {stats[0]:,}")
    print(f"  - Số bản ghi chuẩn 100% sạch  : {stats[1]:,} ({stats[1]/stats[0]*100:.2f}%)")
    print(f"  - Số bản ghi có cờ cảnh báo   : {stats[2]:,} ({stats[2]/stats[0]*100:.2f}%)")
    print(f"    + TINH_LECH_XA             : {stats[3]:,}")
    print(f"    + XA_MO_HO (00099...)      : {stats[4]:,}")
    print(f"    + XA_KHONG_MAP             : {stats[5]:,}")
    print(f"    + TINH_KHONG_MAP           : {stats[6]:,}")
    print(f"    + NGAY_SINH_LOI            : {stats[7]:,}")
    print(f"    + PHONE_LOI                : {stats[8]:,}")
    print(f"    + CCCD_THIEU_12_SO         : {stats[9]:,}")
    print(f"    + QUOC_TICH_LOI            : {stats[10]:,}")
    print(f"    + DAN_TOC_LOI              : {stats[11]:,}")

    cur.close()
    conn.close()

    total_time = time.time() - start_time
    print("\n" + "=" * 80)
    print(f"[+] TỔNG KẾT: JOB FULL LOAD C360 HOÀN THÀNH XUẤT SẮC TRONG {total_time/60:.2f} PHÚT.")
    print("=" * 80)

if __name__ == "__main__":
    run_full_load()

