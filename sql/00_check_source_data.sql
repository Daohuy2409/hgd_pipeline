-- =============================================================================
-- streaming_pipeline/sql/00_check_source_data.sql
-- BỘ CÂU LỆNH KIỂM TRA DỮ LIỆU NGUỒN (CHẶNG 1: SCHEMA VSS)
-- Kết nối: Host = 20.2.252.69 | Port = 5432 | DB = datahub | User = vss_admin
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. KIỂM TRA CẤU TRÚC PARTITION & SỐ DÒNG TỪNG PARTITION CỦA BẢNG NGUỒN
-- -----------------------------------------------------------------------------
SELECT
    inhrelid::regclass AS ten_partition,
    pg_get_expr(c.relpartbound, c.oid) AS dai_gia_tri_ma_tinh,
    c.reltuples::bigint AS so_dong_uoc_luong,
    pg_size_pretty(pg_total_relation_size(inhrelid)) AS dung_luong
FROM pg_inherits i
JOIN pg_class c ON i.inhrelid = c.oid
WHERE i.inhparent = 'vss.vss_ho_gd_nhankhau'::regclass
ORDER BY 1;

-- -----------------------------------------------------------------------------
-- 2. KIỂM TRA 3 BẢNG DANH MỤC (QUỐC TỊCH, DÂN TỘC, ĐỊA BÀN HÀNH CHÍNH)
-- -----------------------------------------------------------------------------
SELECT 'vss_dm_quoc_tich' AS bang_danh_muc, COUNT(*) AS so_dong FROM vss.vss_dm_quoc_tich
UNION ALL
SELECT 'vss_dm_dantoc (Tổng: hiện hành + lịch sử)', COUNT(*) FROM vss.vss_dm_dantoc
UNION ALL
SELECT 'vss_dm_dbhc (Tổng địa bàn)', COUNT(*) FROM vss.vss_dm_dbhc
UNION ALL
SELECT 'vss_dm_dbhc (Đang hiệu lực sau sáp nhập 2025)', COUNT(*) FROM vss.vss_dm_dbhc WHERE ngay_het_hieu_luc = TIMESTAMP '2099-12-31 00:00:00';

-- Kiểm tra mã xã cũ '00099' bị tách ra >= 2 xã mới (Trường hợp MƠ HỒ - MO_HO)
SELECT id, ma_dbhc, ma_cha, ten, ma_dbhc_sn
FROM vss.vss_dm_dbhc
WHERE ma_dbhc_sn LIKE '%00099%' AND ngay_het_hieu_luc = TIMESTAMP '2099-12-31 00:00:00';

-- -----------------------------------------------------------------------------
-- 3. BẢNG TỔNG HỢP TỶ LỆ CÁC TRƯỜNG HỢP DỮ LIỆU & LỖI CÀI CẮM
-- (Lưu ý: Dùng điều kiện ma_cd <= '0000500000' để lấy 500k công dân đầu tiên
--  trải đều trên cả 6 Partitions thông qua PK Index Scan siêu tốc)
-- -----------------------------------------------------------------------------
WITH sample_data AS (
    SELECT * FROM vss.vss_ho_gd_nhankhau WHERE ma_cd <= '0000500000'
)
SELECT
    COUNT(*) AS tong_so_dong_mau,
    COUNT(DISTINCT ma_cd) AS so_cong_dan_duy_nhat,
    ROUND(100.0 * (COUNT(*) - COUNT(DISTINCT ma_cd)) / COUNT(DISTINCT ma_cd), 2) AS pct_cong_dan_da_ho_khau,

    -- Lọc nghiệp vụ: TYPEID IN ('GT','GM','GG','GK') & TRANG_THAI_DUYET IN (1,3,4)
    ROUND(100.0 * COUNT(*) FILTER (WHERE typeid IN ('GT','GM','GG','GK')) / COUNT(*), 2) AS pct_typeid_giam,
    ROUND(100.0 * COUNT(*) FILTER (WHERE trang_thai_duyet IN (1,3,4)) / COUNT(*), 2) AS pct_duyet_khong_hl,

    -- Định dạng MA_TINH
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_tinh LIKE '%TTT' AND ma_tinh NOT IN ('00TTT','99TTT')) / COUNT(*), 2) AS pct_tinh_NNTTT,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_tinh = '34TTT') / COUNT(*), 2) AS pct_tinh_cu_sap_nhap_34TTT,
    ROUND(100.0 * COUNT(*) FILTER (WHERE LENGTH(ma_tinh) = 3 AND ma_tinh ~ '^[0-9]+$') / COUNT(*), 2) AS pct_tinh_3_so_0NN,
    ROUND(100.0 * COUNT(*) FILTER (WHERE LENGTH(ma_tinh) <= 2 AND ma_tinh ~ '^[0-9]+$') / COUNT(*), 2) AS pct_tinh_2_so_NN,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_tinh IN ('00TTT', '99TTT')) / COUNT(*), 2) AS pct_tinh_rong_hoac_sai,

    -- Định dạng MA_XA
    ROUND(100.0 * COUNT(*) FILTER (WHERE LENGTH(ma_xa) < 5 AND ma_xa ~ '^[0-9]+$') / COUNT(*), 2) AS pct_xa_mat_so_0_dau,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_xa = '00099') / COUNT(*), 2) AS pct_xa_mo_ho_tach_doi,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_xa = '14710') / COUNT(*), 2) AS pct_xa_het_hl_khong_map,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_xa IN ('00000', '99999')) / COUNT(*), 2) AS pct_xa_sai_00000_99999,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ma_xa IS NULL) / COUNT(*), 2) AS pct_xa_null,

    -- Định dạng NGAY_SINH
    ROUND(100.0 * COUNT(*) FILTER (WHERE ngay_sinh % 10000 = 0) / COUNT(*), 2) AS pct_ns_chi_co_nam_YYYY0000,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ngay_sinh % 100 = 0 AND ngay_sinh % 10000 != 0) / COUNT(*), 2) AS pct_ns_nam_thang_YYYYMM00,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ngay_sinh::text LIKE '%0230') / COUNT(*), 2) AS pct_ns_sai_lich_30_02,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ngay_sinh IS NULL) / COUNT(*), 2) AS pct_ns_null,

    -- CCCD / CMND / SĐT / Quốc tịch / Dân tộc / Họ tên
    ROUND(100.0 * COUNT(*) FILTER (WHERE so_cccd IS NOT NULL) / COUNT(*), 2) AS pct_co_cccd_12_so,
    ROUND(100.0 * COUNT(*) FILTER (WHERE so_cmtnd IS NOT NULL) / COUNT(*), 2) AS pct_chi_co_cmnd_9_so,
    ROUND(100.0 * COUNT(*) FILTER (WHERE phone_number LIKE '84%' OR LENGTH(phone_number) < 10 OR phone_number IS NULL) / COUNT(*), 2) AS pct_sdt_can_chuan_hoa_hoac_loi,
    ROUND(100.0 * COUNT(*) FILTER (WHERE quoc_tich = '233') / COUNT(*), 2) AS pct_qt_luu_id_233,
    ROUND(100.0 * COUNT(*) FILTER (WHERE quoc_tich = 'XX') / COUNT(*), 2) AS pct_qt_sai_XX,
    ROUND(100.0 * COUNT(*) FILTER (WHERE dm_dan_toc_id = 9999) / COUNT(*), 2) AS pct_dantoc_sai_9999,
    ROUND(100.0 * COUNT(*) FILTER (WHERE ho_ten LIKE ' %') / COUNT(*), 2) AS pct_hoten_thua_khoang_trang
FROM sample_data;

-- -----------------------------------------------------------------------------
-- 4. XEM MẪU CÁC BẢN GHI CỤ THỂ CHO TỪNG TRƯỜNG HỢP NGHIỆP VỤ
-- -----------------------------------------------------------------------------

-- 4.1. Mẫu công dân xuất hiện ở nhiều hộ gia đình (có modify_date khác nhau)
SELECT ma_cd, ma_ho_gd, ho_ten, qh_chu_ho, ischu_ho, modify_date
FROM vss.vss_ho_gd_nhankhau
WHERE ma_cd IN ('0000000020', '0000000040', '0000000060')
ORDER BY ma_cd, modify_date DESC;

-- 4.2. Mẫu bản ghi thuộc diện bị lọc nghiệp vụ (TYPEID giảm: GT, GM, GG, GK hoặc TRANG_THAI_DUYET: 1, 3, 4)
SELECT ma_cd, ma_ho_gd, ho_ten, typeid, trang_thai_duyet
FROM vss.vss_ho_gd_nhankhau
WHERE ma_cd <= '0000001000' AND (typeid IS NOT NULL OR trang_thai_duyet IN (1, 3, 4))
LIMIT 10;

-- 4.3. Mẫu bản ghi Tỉnh lệch Xã (Ví dụ: Xã '14845' thuộc Tỉnh Thanh Hóa 38TTT nhưng MA_TINH lại ghi '79TTT' TP.HCM)
SELECT ma_cd, ma_ho_gd, ma_tinh, ma_xa, dia_chi
FROM vss.vss_ho_gd_nhankhau
WHERE ma_cd <= '0000001000' AND ma_xa = '14845' AND ma_tinh = '79TTT'
LIMIT 10;

-- 4.4. Mẫu bản ghi Xã mất số 0 đầu & Xã mơ hồ ('00099')
SELECT ma_cd, ma_tinh, ma_xa, dia_chi
FROM vss.vss_ho_gd_nhankhau
WHERE ma_cd <= '0000005000' AND ((LENGTH(ma_xa) < 5 AND ma_xa ~ '^[0-9]+$') OR ma_xa = '00099')
LIMIT 10;
