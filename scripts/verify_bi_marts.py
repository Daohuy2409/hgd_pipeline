import os
import psycopg2
import time

conn = psycopg2.connect(
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", "5432")),
    user=os.getenv("DB_USER", "vss_admin"),
    password=os.environ["DB_PASS"],
    dbname=os.getenv("DB_NAME", "datahub"),
)
cur = conn.cursor()

print("=" * 80)
print("   KIỂM TRA CHẤT LƯỢNG VÀ HIỆU NĂNG 7 BẢNG BI DATA MARTS SAU KHI CONSUMER CHẠY")
print("=" * 80)

# 1. So khớp tổng số C360 vs KPI Mart
cur.execute("SELECT count(*) FROM c360.thong_tin_ca_nhan;")
c360_cnt = cur.fetchone()[0]

cur.execute("SELECT tong_so_nguoi, so_co_cccd_12, so_chi_co_cmnd_9, so_chua_co_dinh_danh, so_sach_hoan_toan, so_co_loi, updated_at FROM c360.bi_kpi_tong_hop WHERE id = 1;")
kpi = cur.fetchone()

print(f"\n1. ĐỐI CHIẾU SỐ LƯỢNG CÔNG DÂN TỔNG THỂ:")
print(f"   - C360 Gold Layer        : {c360_cnt:,} người")
print(f"   - BI KPI Mart            : {kpi[0]:,} người")
print(f"   - Có CCCD 12 số          : {kpi[1]:,} người ({(kpi[1]/kpi[0]*100):.2f}%)")
print(f"   - Chỉ có CMND 9 số       : {kpi[2]:,} người ({(kpi[2]/kpi[0]*100):.2f}%)")
print(f"   - Chưa có định danh      : {kpi[3]:,} người ({(kpi[3]/kpi[0]*100):.2f}%)")
print(f"   - Dữ liệu sạch 100%      : {kpi[4]:,} người ({(kpi[4]/kpi[0]*100):.2f}%)")
print(f"   - Dữ liệu có lỗi DQ_FLAGS: {kpi[5]:,} người ({(kpi[5]/kpi[0]*100):.2f}%)")
print(f"   - Thời điểm cập nhật Mart: {kpi[6]}")
print(f"   -> ĐỘ LỆCH TỔNG SỐ       : {abs(c360_cnt - kpi[0])} ({'✅ KHỚP TUYỆT ĐỐI' if c360_cnt == kpi[0] else '⚡ Vi sai delta'})")

# 2. Kiểm tra Nhóm tuổi & Giới tính
print(f"\n2. BẢNG PHÂN BỔ NHÓM TUỔI & GIỚI TÍNH (c360.bi_nhom_tuoi_gioi_tinh):")
t0 = time.time()
cur.execute("SELECT nhom_tuoi, so_nam, so_nu, tong_so FROM c360.bi_nhom_tuoi_gioi_tinh ORDER BY thu_tu;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - {r[0]:<30}: Nam={r[1]:,}, Nữ={r[2]:,}, Tổng={r[3]:,}")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 3. Kiểm tra Dân tộc thiểu số
print(f"\n3. BẢNG DÂN TỘC THIỂU SỐ (Top 5 đông nhất):")
t0 = time.time()
cur.execute("SELECT ten_dan_toc, so_nguoi FROM c360.bi_dan_toc_thieu_so ORDER BY so_nguoi DESC LIMIT 5;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - Dân tộc {r[0]:<15}: {r[1]:,} người")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 4. Kiểm tra Dân số theo Tỉnh
print(f"\n4. BẢNG ĐỊA BÀN TỈNH (Top 5 tỉnh theo Thường trú):")
t0 = time.time()
cur.execute("SELECT ma_tinh, ten_tinh, so_thuong_tru, so_tinh_goc, so_co_cccd_12 FROM c360.bi_dia_ban_tinh ORDER BY so_thuong_tru DESC LIMIT 5;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - {r[0]} ({r[1]}): Thường trú={r[2]:,}, Tỉnh gốc={r[3]:,}, CCCD 12={r[4]:,}")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 5. Kiểm tra 9 chỉ tiêu Chất lượng Dữ liệu
print(f"\n5. BẢNG CHẤT LƯỢNG DỮ LIỆU TỔNG QUAN (11/9 Chỉ tiêu DQ Mart):")
t0 = time.time()
cur.execute("SELECT ma_loi, ten_loi, so_ban_ghi FROM c360.bi_chat_luong_tong_quan ORDER BY thu_tu;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - [{r[0]}] {r[1]:<45}: {r[2]:,} bản ghi")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 6. Kiểm tra Xếp hạng Tỉnh bẩn nhất
print(f"\n6. XẾP HẠNG TỈNH CÓ TỶ LỆ DỮ LIỆU BẨN CAO NHẤT (Top 5):")
t0 = time.time()
cur.execute("""
    SELECT ma_tinh, ten_tinh, tong_so_cong_dan, so_co_loi,
           ROUND(so_co_loi * 100.0 / NULLIF(tong_so_cong_dan, 0), 2) AS pct_loi
    FROM c360.bi_chat_luong_theo_tinh
    WHERE tong_so_cong_dan > 0
    ORDER BY pct_loi DESC
    LIMIT 5;
""")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - {r[0]} ({r[1]}): Lỗi={r[3]:,} / Tổng={r[2]:,} ({r[4]}% lỗi)")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 7. Kiểm tra View Giám sát đồng bộ
print(f"\n7. VIEW GIÁM SÁT ĐỒNG BỘ VẬN HÀNH (c360.v_bi_sync_monitoring - 3 mẻ gần nhất):")
t0 = time.time()
cur.execute("SELECT bat_dau, so_khoa, so_merge, so_xoa, thoi_gian_ms, trang_thai FROM c360.v_bi_sync_monitoring ORDER BY bat_dau DESC LIMIT 3;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - {r[0]}: Biến động={r[1]}, Merge={r[2]}, Xóa={r[3]}, Thời gian={r[4]}ms [{r[5]}]")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

# 8. Kiểm tra View Lịch sử Đối soát 3 tầng
print(f"\n8. VIEW LỊCH SỬ ĐỐI SOÁT 3 TẦNG (c360.v_bi_reconciliation_history):")
t0 = time.time()
cur.execute("SELECT run_time, mode, diff_vss_mirror, diff_mirror_c360, cnt_orphans, clean_records_pct, status FROM c360.v_bi_reconciliation_history ORDER BY run_time DESC LIMIT 2;")
rows = cur.fetchall()
dur_ms = (time.time() - t0) * 1000
for r in rows:
    print(f"   - {r[0]} [{r[1]}]: Lệch VSS-Mirror={r[2]}, Lệch Mirror-C360={r[3]}, Mồ côi={r[4]}, Tỷ lệ sạch={r[5]}% [{r[6]}]")
print(f"   -> Thời gian truy vấn Superset: {dur_ms:.2f} ms")

conn.close()
