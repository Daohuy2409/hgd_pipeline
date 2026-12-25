#!/usr/bin/env python3
"""
streaming_pipeline/scripts/01_seed_source_partitioned.py
Sinh dữ liệu bảng nguồn vss.vss_ho_gd_nhankhau (Mặc định: 30,000,000 công dân):
1. Thiết kế bảng nguồn có PARTITION BY RANGE (ma_tinh) đúng yêu cầu Mục 2.1 đề bài.
2. Đồng bộ 100% với 3 bảng danh mục thực tế (Quốc tịch, Dân tộc hiện hành 171..224 & lịch sử 1..54, Địa bàn hành chính 2025).
3. Cài cắm đầy đủ các trường hợp dữ liệu thực tế & lỗi DQ:
   - Đa hộ khẩu (~5%)
   - Lọc nghiệp vụ TYPEID IN ('GT','GM','GG','GK') (~3%) & TRANG_THAI_DUYET IN (1,3,4) (~3%)
   - Mã tỉnh: NNTTT, 0NN, NN, 00TTT, 99TTT, Tỉnh lệch Xã
   - Mã xã: Hiện hành, Sáp nhập (ma_dbhc_sn), Xã mơ hồ (tách thành >=2 xã mới), Mất số 0 đầu, 00000, 99999, NULL
   - Ngày sinh: YYYYMMDD, YYYY0000, YYYYMM00, sai lịch 30/02, NULL
   - CCCD 12 số / CMND 9 số / SĐT lỗi / Quốc tịch ID 233 & lỗi XX / Dân tộc lỗi 9999 / Họ tên thừa khoảng trắng
"""

import os
import io
import time
import datetime
import argparse
from multiprocessing import Pool
import psycopg2

DB_CONFIG = {
    "host": os.environ.get("PG_HOST", "localhost"),
    "port": int(os.environ.get("PG_PORT", 5432)),
    "user": os.environ.get("PG_USER", "vss_admin"),
    "password": os.getenv("PG_PASS") or os.environ["DB_PASS"],
    "dbname": os.environ.get("PG_DB", "datahub")
}

HO_LIST = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng", "Bùi", "Đỗ", "Hồ", "Ngô", "Dương", "Lý"]
HO_KD_LIST = ["NGUYEN", "TRAN", "LE", "PHAM", "HOANG", "HUYNH", "PHAN", "VU", "VO", "DANG", "BUI", "DO", "HO", "NGO", "DUONG", "LY"]

DEM_NAM = ["Văn", "Đức", "Minh", "Thanh", "Ngọc", "Quang", "Hữu", "Hải", "Xuân", "Kim", "Tiến", "Bảo"]
DEM_NAM_KD = ["VAN", "DUC", "MINH", "THANH", "NGOC", "QUANG", "HUU", "HAI", "XUAN", "KIM", "TIEN", "BAO"]

DEM_NU = ["Thị", "Ngọc", "Thu", "Mai", "Phương", "Hải", "Xuân", "Thanh", "Kim", "Ánh", "Hồng"]
DEM_NU_KD = ["THI", "NGOC", "THU", "MAI", "PHUONG", "HAI", "XUAN", "THANH", "KIM", "ANH", "HONG"]

TEN_NAM = ["Anh", "Bình", "Dũng", "Giang", "Hà", "Hải", "Hiếu", "Hùng", "Huy", "Khánh", "Long", "Nam", "Phong", "Quân", "Sơn", "Thắng", "Tùng", "Việt"]
TEN_NAM_KD = ["ANH", "BINH", "DUNG", "GIANG", "HA", "HAI", "HIEU", "HUNG", "HUY", "KHANH", "LONG", "NAM", "PHONG", "QUAN", "SON", "THANG", "TUNG", "VIET"]

TEN_NU = ["Anh", "Bình", "Châu", "Dung", "Giang", "Hà", "Hạnh", "Hoa", "Hương", "Lan", "Linh", "Mai", "Nga", "Nhung", "Phương", "Quỳnh", "Thảo", "Trang", "Yến"]
TEN_NU_KD = ["ANH", "BINH", "CHAU", "DUNG", "GIANG", "HA", "HANH", "HOA", "HUONG", "LAN", "LINH", "MAI", "NGA", "NHUNG", "PHUONG", "QUYNH", "THAO", "TRANG", "YEN"]

TYPEID_GIAM = ["GT", "GM", "GG", "GK"]
DUYET_LOI = ["1", "3", "4"]

PROVINCES = [
    {
        "ma_tinh_chuan": "001",
        "tinh_name": "Thành phố Hà Nội",
        "tinh_variations": ["01TTT", "001", "01"],
        # 00004, 00008, 00025: hiện hành; 00001, 00006, 00013, 00019, 00028: mã cũ sáp nhập; 00099: mã xã cũ bị tách ra 2 xã mới (MO_HO)
        "xa_hop_le": ["00004", "00008", "00025", "00001", "00006", "00007", "00013", "00019", "00028", "00031", "00037", "00040"],
        "xa_mo_ho": "00099"
    },
    {
        "ma_tinh_chuan": "038",
        "tinh_name": "Tỉnh Thanh Hóa",
        "tinh_variations": ["38TTT", "038", "38"],
        "xa_hop_le": ["14719", "14722", "14821", "14845", "14890", "16435"],
        "xa_mo_ho": "00099"
    },
    {
        "ma_tinh_chuan": "079",
        "tinh_name": "Thành phố Hồ Chí Minh",
        "tinh_variations": ["79TTT", "079", "79"],
        "xa_hop_le": ["26734", "26737", "26740", "26743", "26746", "26749"],
        "xa_mo_ho": "00099"
    },
    {
        "ma_tinh_chuan": "033",
        "tinh_name": "Tỉnh Hưng Yên",
        "tinh_variations": ["33TTT", "033", "33"],
        # Có cả trường hợp mã tỉnh cũ Thái Bình 34TTT / 034 / 34 đã sáp nhập vào Hưng Yên 33
        "xa_hop_le": ["11500", "11503", "11506", "12001", "12004"],
        "xa_mo_ho": "00099"
    }
]


def setup_partitioned_table_and_reference(conn):
    """
    1. Đảm bảo trong vss_dm_dbhc có cài mã xã cũ '00099' nằm ở 2 phường mới (00004 và 00008 của Hà Nội)
       để kiểm thử trường hợp XA_MO_HO (1 xã cũ tách ra >= 2 xã mới).
    2. Tạo lại bảng vss.vss_ho_gd_nhankhau với PARTITION BY RANGE (ma_tinh) chuẩn theo Mục 2.1 đề bài.
    """
    with conn.cursor() as cur:
        print("[1/4] Chuẩn bị danh mục & tạo bảng nguồn PARTITION BY RANGE (ma_tinh)...", flush=True)
        cur.execute("CREATE SCHEMA IF NOT EXISTS vss;")

        # Cài mã xã cũ '00099' vào 2 phường mới 00004 và 00008 (cùng thuộc Hà Nội '01') để test XA_MO_HO
        cur.execute("""
            UPDATE vss.vss_dm_dbhc
            SET ma_dbhc_sn = CASE
                WHEN ma_dbhc_sn IS NULL OR ma_dbhc_sn = '' THEN '00099'
                WHEN ma_dbhc_sn NOT LIKE '%00099%' THEN ma_dbhc_sn || ';00099'
                ELSE ma_dbhc_sn
            END
            WHERE ma_dbhc IN ('00004', '00008') AND ngay_het_hieu_luc = TIMESTAMP '2099-12-31 00:00:00';
        """)

        # Xóa bảng cũ (nếu có) để tạo lại cấu trúc Partitioned Table sạch sẽ
        cur.execute("DROP TABLE IF EXISTS vss.vss_ho_gd_nhankhau CASCADE;")

        cur.execute("""
            CREATE TABLE vss.vss_ho_gd_nhankhau (
                ma_cd                    VARCHAR(30) NOT NULL,
                ma_ho_gd                 VARCHAR(30) NOT NULL,
                ho_ten                   VARCHAR(250),
                ho_ten_unsigned          VARCHAR(250),
                gioi_tinh                CHAR(1),
                ngay_sinh                NUMERIC(10,0),
                noi_sinh                 VARCHAR(250),
                so_cccd                  VARCHAR(50),
                so_cmtnd                 VARCHAR(50),
                phone_number             VARCHAR(50),
                email_acc                VARCHAR(50),
                ma_tinh                  VARCHAR(10) NOT NULL,
                ma_xa                    VARCHAR(10),
                dia_chi                  VARCHAR(500),
                quoc_tich                VARCHAR(10),
                dm_dan_toc_id            BIGINT,
                typeid                   VARCHAR(2),
                trang_thai_duyet         NUMERIC(2) DEFAULT 0,
                qh_chu_ho                VARCHAR(2),
                ischu_ho                 CHAR(1),
                ma_cd_old                VARCHAR(30),
                so_giay_ks               VARCHAR(50),
                noi_ks                   VARCHAR(250),
                xac_thuc_bca             NUMERIC(2),
                created_date             TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                modify_date              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            ) PARTITION BY RANGE (ma_tinh);
        """)

        # Tạo các Partition theo dải MA_TINH
        cur.execute("""
            CREATE TABLE vss.vss_nhankhau_p_00_02   PARTITION OF vss.vss_ho_gd_nhankhau FOR VALUES FROM ('00') TO ('02');
            CREATE TABLE vss.vss_nhankhau_p_02_10   PARTITION OF vss.vss_ho_gd_nhankhau FOR VALUES FROM ('02') TO ('10');
            CREATE TABLE vss.vss_nhankhau_p_10_36   PARTITION OF vss.vss_ho_gd_nhankhau FOR VALUES FROM ('10') TO ('36');
            CREATE TABLE vss.vss_nhankhau_p_36_70   PARTITION OF vss.vss_ho_gd_nhankhau FOR VALUES FROM ('36') TO ('70');
            CREATE TABLE vss.vss_nhankhau_p_70_95   PARTITION OF vss.vss_ho_gd_nhankhau FOR VALUES FROM ('70') TO ('95');
            CREATE TABLE vss.vss_nhankhau_p_default PARTITION OF vss.vss_ho_gd_nhankhau DEFAULT;
        """)

        conn.commit()
        print("  -> Đã khởi tạo bảng vss.vss_ho_gd_nhankhau với 6 Partitions theo dải MA_TINH!", flush=True)


def generate_csv_buffer(start_idx, count):
    buffer = io.StringIO()

    for i in range(start_idx, start_idx + count):
        ma_cd = f"{i:010d}"
        ho_id = (i // 3) + 1
        ma_ho = f"HOGD_{ho_id:08d}"

        is_male = (i % 2 == 0)
        gioi_tinh = "1" if is_male else "2"
        ho = HO_LIST[i % len(HO_LIST)]
        ho_kd = HO_KD_LIST[i % len(HO_LIST)]

        if is_male:
            dem = DEM_NAM[i % len(DEM_NAM)]
            dem_kd = DEM_NAM_KD[i % len(DEM_NAM)]
            ten = TEN_NAM[i % len(TEN_NAM)]
            ten_kd = TEN_NAM_KD[i % len(TEN_NAM)]
        else:
            dem = DEM_NU[i % len(DEM_NU)]
            dem_kd = DEM_NU_KD[i % len(DEM_NU)]
            ten = TEN_NU[i % len(TEN_NU)]
            ten_kd = TEN_NU_KD[i % len(TEN_NU)]

        ho_ten = f"{ho} {dem} {ten}"
        ho_ten_unsigned = f"{ho_kd} {dem_kd} {ten_kd}"

        # 5% thừa khoảng trắng ở đầu/giữa/cuối
        if i % 20 == 0:
            ho_ten = f"   {ho}   {dem}   {ten}  "
            ho_ten_unsigned = f"   {ho_kd}   {dem_kd}   {ten_kd}  "

        prov = PROVINCES[i % len(PROVINCES)]
        ma_tinh_chuan = prov["ma_tinh_chuan"]

        # Các dạng dữ liệu của MA_TINH
        r_t = (i * 7) % 100
        if r_t < 55:
            ma_tinh = prov["tinh_variations"][0]  # NNTTT
        elif r_t < 60 and ma_tinh_chuan == "033":
            ma_tinh = "34TTT"                     # Tỉnh Thái Bình cũ sáp nhập vào Hưng Yên 33
        elif r_t < 80:
            ma_tinh = prov["tinh_variations"][1]  # 0NN
        elif r_t < 95:
            ma_tinh = prov["tinh_variations"][2]  # NN
        elif r_t < 97:
            ma_tinh = "00TTT"                     # Mã rỗng
        elif r_t < 98:
            ma_tinh = "99TTT"                     # Mã tỉnh sai không tồn tại
        else:
            other = PROVINCES[(i + 1) % len(PROVINCES)]
            ma_tinh = other["tinh_variations"][0] # Tỉnh lệch Xã

        # Các dạng dữ liệu của MA_XA
        r_x = (i * 13) % 100
        if r_x < 80:
            base_x = prov["xa_hop_le"][i % len(prov["xa_hop_le"])]
            # Khoảng 8% mã xã bắt đầu bằng '0' bị mất số 0 đầu do lỗi ép kiểu số
            ma_xa = str(int(base_x)) if (i % 12 == 0 and base_x.startswith("0")) else base_x
        elif r_x < 83:
            ma_xa = prov["xa_mo_ho"]              # Xã cũ bị tách ra >= 2 xã mới (MO_HO)
        elif r_x < 86:
            ma_xa = "14710"                       # Xã không map được (XA_KHONG_MAP)
        elif r_x < 88:
            ma_xa = "00000"
        elif r_x < 90:
            ma_xa = "99999"
        else:
            ma_xa = "\\N"                         # NULL

        # Ngày sinh (NGAY_SINH kiểu NUMBER)
        year = 1950 + (i % 70)
        month = 1 + (i % 12)
        day = 1 + (i % 28)
        r_ns = (i * 17) % 100
        if r_ns < 85:
            ngay_sinh = str(year * 10000 + month * 100 + day)
        elif r_ns < 90:
            ngay_sinh = str(year * 10000)                # YYYY0000
        elif r_ns < 94:
            ngay_sinh = str(year * 10000 + month * 100)  # YYYYMM00
        elif r_ns < 97:
            ngay_sinh = str(year * 10000 + 230)          # Sai lịch 30/02
        else:
            ngay_sinh = "\\N"

        # CCCD 12 số / CMND 9 số
        century_gender = (0 if is_male else 1) + (2 if year >= 2000 else 0)
        yy = year % 100
        if (i % 10) != 0:
            so_cccd = f"{int(ma_tinh_chuan):03d}{century_gender}{yy:02d}{(i % 999999):06d}"
            so_cmtnd = "\\N"
        else:
            so_cccd = "\\N"
            so_cmtnd = f"{(100000000 + (i % 899999999))}"

        # SĐT có cả chuẩn 09..., 849..., thiếu số 0 đầu, số sai
        r_p = i % 20
        if r_p == 0:
            phone_number = "\\N"
        elif r_p == 1:
            phone_number = f"8491{(i % 8999999):07d}"
        elif r_p == 2:
            phone_number = f"91{(i % 8999999):07d}"
        elif r_p == 3:
            phone_number = "12345"
        else:
            phone_number = f"091{(i % 8999999):07d}"

        email_acc = f"user_{i}@example.com" if (i % 3 == 0) else "\\N"
        dia_chi = f"Số {i % 300}, phố {ten}, {prov['tinh_name']}"

        # Quốc tịch: VN, 233, US, XX
        r_q = (i * 19) % 100
        if r_q < 93:
            quoc_tich = "VN"
        elif r_q < 96:
            quoc_tich = "233"
        elif r_q < 98:
            quoc_tich = "US"
        else:
            quoc_tich = "XX"

        # Dân tộc: dùng cả ID hiện hành (171..185), ID lịch sử (1..15) và ID lỗi 9999
        if i % 100 == 0:
            dm_dan_toc_id = "9999"
        elif i % 10 < 5:
            dm_dan_toc_id = "171"  # Kinh (ID hiện hành từ CSV)
        elif i % 10 < 8:
            dm_dan_toc_id = "1"    # Kinh (ID lịch sử theo đề bài)
        else:
            dm_dan_toc_id = str(171 + (i % 15))

        # Lọc nghiệp vụ: TYPEID IN ('GT','GM','GG','GK') (~3%) & TRANG_THAI_DUYET IN (1,3,4) (~2%)
        typeid = TYPEID_GIAM[i % 4] if (i % 33 == 0) else "\\N"
        trang_thai_duyet = DUYET_LOI[i % 3] if (i % 50 == 0) else "0"

        is_chu_ho = (i % 3 == 1)
        qh_chu_ho = "CH" if is_chu_ho else "TV"
        ischu_ho = "1" if is_chu_ho else "0"

        ma_cd_old = f"OLD_{i:09d}" if (i % 25 == 0) else "\\N"
        so_giay_ks = f"GKS_{ma_cd}"
        noi_ks = prov["tinh_name"]
        xac_thuc_bca = "1" if so_cccd != "\\N" else "0"
        dt_str = "2025-06-01 08:00:00"

        buffer.write(
            f"{ma_cd}\t{ma_ho}\t{ho_ten}\t{ho_ten_unsigned}\t{gioi_tinh}\t{ngay_sinh}\t{prov['tinh_name']}\t"
            f"{so_cccd}\t{so_cmtnd}\t{phone_number}\t{email_acc}\t{ma_tinh}\t{ma_xa}\t{dia_chi}\t"
            f"{quoc_tich}\t{dm_dan_toc_id}\t{typeid}\t{trang_thai_duyet}\t{qh_chu_ho}\t{ischu_ho}\t"
            f"{ma_cd_old}\t{so_giay_ks}\t{noi_ks}\t{xac_thuc_bca}\t{dt_str}\t{dt_str}\n"
        )

        # 5% công dân xuất hiện ở nhiều hộ gia đình với modify_date mới hơn
        if i % 20 == 0:
            extra_ho = f"HOGD_{(ho_id + 50000000):08d}"
            buffer.write(
                f"{ma_cd}\t{extra_ho}\t{ho_ten}\t{ho_ten_unsigned}\t{gioi_tinh}\t{ngay_sinh}\t{prov['tinh_name']}\t"
                f"{so_cccd}\t{so_cmtnd}\t{phone_number}\t{email_acc}\t{ma_tinh}\t{ma_xa}\t{dia_chi}\t"
                f"{quoc_tich}\t{dm_dan_toc_id}\t{typeid}\t{trang_thai_duyet}\tTV\t0\t"
                f"{ma_cd_old}\t{so_giay_ks}\t{noi_ks}\t{xac_thuc_bca}\t{dt_str}\t2025-09-01 08:00:00\n"
            )

    buffer.seek(0)
    return buffer


def worker_load_chunk(task_args):
    chunk_id, start_idx, count, db_config = task_args
    t_start = time.time()
    buf = generate_csv_buffer(start_idx, count)

    conn = psycopg2.connect(**db_config)
    try:
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = off;")
            cur.copy_expert("""
                COPY vss.vss_ho_gd_nhankhau (
                    ma_cd, ma_ho_gd, ho_ten, ho_ten_unsigned, gioi_tinh, ngay_sinh, noi_sinh,
                    so_cccd, so_cmtnd, phone_number, email_acc, ma_tinh, ma_xa, dia_chi,
                    quoc_tich, dm_dan_toc_id, typeid, trang_thai_duyet, qh_chu_ho, ischu_ho,
                    ma_cd_old, so_giay_ks, noi_ks, xac_thuc_bca, created_date, modify_date
                ) FROM STDIN WITH (FORMAT text, NULL '\\N')
            """, buf)
            conn.commit()
    finally:
        conn.close()

    return (chunk_id, count, time.time() - t_start)


def run_parallel_seed(total_citizens, num_workers, chunk_size):
    print(f"\n[2/4] Nạp đa luồng vào bảng Partitioned vss.vss_ho_gd_nhankhau...", flush=True)
    print(f"  * Quy mô công dân: {total_citizens:,} (~{int(total_citizens * 1.05):,} dòng)", flush=True)
    print(f"  * Số worker song song: {num_workers} | Chunk size: {chunk_size:,}", flush=True)

    tasks = []
    chunk_id = 0
    for start in range(1, total_citizens + 1, chunk_size):
        count = min(chunk_size, total_citizens - start + 1)
        tasks.append((chunk_id, start, count, DB_CONFIG))
        chunk_id += 1

    t0 = time.time()
    completed = 0
    last_report = 0
    report_step = max(500000, total_citizens // 15)

    with Pool(processes=num_workers) as pool:
        for cid, count, _ in pool.imap_unordered(worker_load_chunk, tasks):
            completed += count
            if (completed - last_report >= report_step) or (completed == total_citizens):
                elapsed = time.time() - t0
                pct = (completed / total_citizens) * 100
                speed = completed / elapsed if elapsed > 0 else 0
                eta = str(datetime.timedelta(seconds=int((total_citizens - completed) / speed))) if speed > 0 else "0:00:00"
                now_s = datetime.datetime.now().strftime("%H:%M:%S")
                print(f"[{now_s}] Đã nạp: {completed:10,d} / {total_citizens:,} ({pct:5.1f}%) | "
                      f"Tốc độ: {speed:7,.0f} CD/s | ETA: {eta}", flush=True)
                last_report = completed

    print(f"\n=== HOÀN TẤT NẠP DỮ LIỆU TRONG {time.time() - t0:.1f}s ===", flush=True)


def finalize_index_and_publication(conn):
    with conn.cursor() as cur:
        print("\n[3/4] Tạo Primary Key & Index trên bảng Partitioned...", flush=True)
        t0 = time.time()
        cur.execute("SET maintenance_work_mem = '2GB';")
        cur.execute("SET max_parallel_maintenance_workers = 2;")
        cur.execute("""
            ALTER TABLE vss.vss_ho_gd_nhankhau
            ADD CONSTRAINT pk_vss_ho_gd_nhankhau PRIMARY KEY (ma_cd, ma_ho_gd, ma_tinh);
        """)
        conn.commit()
        print(f"  -> Đã tạo PK Index (ma_cd, ma_ho_gd, ma_tinh) trên toàn bộ 6 Partitions trong {time.time() - t0:.1f}s!", flush=True)

        print("\n[4/4] Cấu hình REPLICA IDENTITY & Publication cho Debezium CDC...", flush=True)
        cur.execute("ALTER TABLE vss.vss_ho_gd_nhankhau REPLICA IDENTITY FULL;")
        for p in ["vss_nhankhau_p_00_02", "vss_nhankhau_p_02_10", "vss_nhankhau_p_10_36",
                  "vss_nhankhau_p_36_70", "vss_nhankhau_p_70_95", "vss_nhankhau_p_default"]:
            cur.execute(f"ALTER TABLE vss.{p} REPLICA IDENTITY FULL;")

        cur.execute("DROP PUBLICATION IF EXISTS dbz_nhankhau_pub;")
        cur.execute("""
            CREATE PUBLICATION dbz_nhankhau_pub
            FOR TABLE vss.vss_ho_gd_nhankhau
            WITH (publish_via_partition_root = true);
        """)
        cur.execute("ANALYZE vss.vss_ho_gd_nhankhau;")
        conn.commit()

        # Thống kê số dòng theo từng Partition
        cur.execute("""
            SELECT
                inhrelid::regclass AS partition_name,
                pg_size_pretty(pg_total_relation_size(inhrelid)) AS partition_size
            FROM pg_inherits
            WHERE inhparent = 'vss.vss_ho_gd_nhankhau'::regclass
            ORDER BY 1;
        """)
        parts = cur.fetchall()
        print("\n========================================================")
        print(" THỐNG KÊ CÁC PARTITION CỦA BẢNG NGUỒN (vss_ho_gd_nhankhau)")
        print("========================================================")
        for p_name, p_size in parts:
            print(f" - {p_name:32s} : {p_size}")
        print("========================================================\n", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=30000000, help="Số công dân cần sinh (mặc định 30M)")
    parser.add_argument("--workers", type=int, default=2, help="Số worker song song")
    parser.add_argument("--chunk-size", type=int, default=100000, help="Batch size")
    args = parser.parse_args()

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        setup_partitioned_table_and_reference(conn)
    finally:
        conn.close()

    run_parallel_seed(args.rows, args.workers, args.chunk_size)

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        finalize_index_and_publication(conn)
    finally:
        conn.close()

