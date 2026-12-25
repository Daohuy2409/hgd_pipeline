-- =============================================================================
-- streaming_pipeline/sql/10_bi_seed_initial.sql
-- NẠP KHỞI TẠO DỮ LIỆU GỐC CHO 7 BẢNG BI DATA MARTS TỪ BẢNG VÀNG C360
-- Chạy ở Bước 2 khi bảng C360 đang tĩnh (tam_dung = 'Y')
-- =============================================================================

-- 1.1. Nạp bảng KPI Tổng hợp
TRUNCATE TABLE c360.bi_kpi_tong_hop;
INSERT INTO c360.bi_kpi_tong_hop (
    id, tong_so_nguoi,
    so_co_cccd_12, so_chi_co_cmnd_9, so_chua_co_dinh_danh,
    so_kinh, so_dan_toc_thieu_so, so_dan_toc_chua_xac_dinh,
    so_nam, so_nu, so_gioi_tinh_khac,
    so_sach_hoan_toan, so_co_loi, updated_at
)
SELECT 
    1,
    COUNT(*),
    COUNT(*) FILTER (WHERE so_dinh_danh IS NOT NULL),
    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL),
    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL),
    COUNT(*) FILTER (WHERE ma_dan_toc = '01' OR dm_dan_toc_id_goc = 1),
    COUNT(*) FILTER (WHERE ma_dan_toc IS NOT NULL AND ma_dan_toc <> '01' AND COALESCE(dm_dan_toc_id_goc, 0) <> 1),
    COUNT(*) FILTER (WHERE ma_dan_toc IS NULL AND COALESCE(dm_dan_toc_id_goc, 0) <> 1),
    COUNT(*) FILTER (WHERE gioi_tinh = '1'),
    COUNT(*) FILTER (WHERE gioi_tinh = '2'),
    COUNT(*) FILTER (WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL),
    COUNT(*) FILTER (WHERE dq_flags IS NULL OR dq_flags = ''),
    COUNT(*) FILTER (WHERE dq_flags IS NOT NULL AND dq_flags <> ''),
    clock_timestamp()
FROM c360.thong_tin_ca_nhan;

-- 1.2. Nạp bảng Nhóm tuổi & Giới tính
TRUNCATE TABLE c360.bi_nhom_tuoi_gioi_tinh;
WITH categorized AS (
    SELECT 
        CASE 
            WHEN ngay_sinh IS NULL OR LENGTH(TRIM(ngay_sinh)) < 4 OR SUBSTRING(TRIM(ngay_sinh), 1, 4) !~ '^[0-9]{4}$' THEN '0. Không xác định'
            WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) < 15 THEN '1. Trẻ em (<15)'
            WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 15 AND 18 THEN '2. Thanh niên (15-18)'
            WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 19 AND 60 THEN '3. Tuổi lao động (19-60)'
            ELSE '4. Ngoài tuổi lao động (>60)'
        END AS nhom_tuoi,
        gioi_tinh
    FROM c360.thong_tin_ca_nhan
)
INSERT INTO c360.bi_nhom_tuoi_gioi_tinh (nhom_tuoi, thu_tu, so_nam, so_nu, so_khac, tong_so)
SELECT 
    nhom_tuoi,
    CASE 
        WHEN nhom_tuoi LIKE '0.%' THEN 0
        WHEN nhom_tuoi LIKE '1.%' THEN 1
        WHEN nhom_tuoi LIKE '2.%' THEN 2
        WHEN nhom_tuoi LIKE '3.%' THEN 3
        ELSE 4
    END AS thu_tu,
    COUNT(*) FILTER (WHERE gioi_tinh = '1') AS so_nam,
    COUNT(*) FILTER (WHERE gioi_tinh = '2') AS so_nu,
    COUNT(*) FILTER (WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL) AS so_khac,
    COUNT(*) AS tong_so
FROM categorized
GROUP BY nhom_tuoi;

-- 1.3. Nạp bảng Dân tộc thiểu số
TRUNCATE TABLE c360.bi_dan_toc_thieu_so;
INSERT INTO c360.bi_dan_toc_thieu_so (ma_dan_toc, ten_dan_toc, so_nguoi)
SELECT 
    ma_dan_toc,
    COALESCE(MAX(ten_dan_toc), 'Dân tộc thiểu số khác') AS ten_dan_toc,
    COUNT(*) AS so_nguoi
FROM c360.thong_tin_ca_nhan
WHERE ma_dan_toc IS NOT NULL
  AND ma_dan_toc <> '01'
  AND COALESCE(dm_dan_toc_id_goc, 0) <> 1
GROUP BY ma_dan_toc;

-- 1.4. Nạp bảng Dân số theo Tỉnh (Thường trú & Tỉnh gốc)
TRUNCATE TABLE c360.bi_dia_ban_tinh;
INSERT INTO c360.bi_dia_ban_tinh (
    ma_tinh, ten_tinh, so_thuong_tru, so_tinh_goc,
    so_co_cccd_12, so_chi_cmnd_9, so_chua_co_dd
)
SELECT 
    COALESCE(ma_tinh, '00TTT') AS ma_tinh,
    COALESCE(MAX(ten_tinh), 'Chưa xác định') AS ten_tinh,
    COUNT(*) AS so_thuong_tru,
    COUNT(*) FILTER (WHERE ma_tinh_goc IS NOT NULL) AS so_tinh_goc,
    COUNT(*) FILTER (WHERE so_dinh_danh IS NOT NULL) AS so_co_cccd_12,
    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL) AS so_chi_cmnd_9,
    COUNT(*) FILTER (WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL) AS so_chua_co_dd
FROM c360.thong_tin_ca_nhan
GROUP BY COALESCE(ma_tinh, '00TTT');

-- 1.5. Nạp bảng Dân số theo Xã/Phường
TRUNCATE TABLE c360.bi_dia_ban_xa;
INSERT INTO c360.bi_dia_ban_xa (ma_tinh, ma_xa, ten_xa, so_cong_dan, so_co_cccd_12)
SELECT 
    COALESCE(ma_tinh, '00TTT') AS ma_tinh,
    COALESCE(ma_xa, '00000') AS ma_xa,
    COALESCE(MAX(ten_xa), 'Chưa xác định') AS ten_xa,
    COUNT(*) AS so_cong_dan,
    COUNT(*) FILTER (WHERE so_dinh_danh IS NOT NULL) AS so_co_cccd_12
FROM c360.thong_tin_ca_nhan
GROUP BY COALESCE(ma_tinh, '00TTT'), COALESCE(ma_xa, '00000');

-- 2.1. Nạp bảng 11 chỉ tiêu Chất lượng Dữ liệu Tổng quan
TRUNCATE TABLE c360.bi_chat_luong_tong_quan;
INSERT INTO c360.bi_chat_luong_tong_quan (ma_loi, ten_loi, thu_tu, so_ban_ghi)
VALUES
    ('XA_KHONG_MAP', 'Xã thường trú không có trong danh mục', 1, 0),
    ('XA_MO_HO', 'Xã mơ hồ (thuộc nhiều xã sau sáp nhập)', 2, 0),
    ('TINH_LECH_XA', 'Tỉnh thường trú không khớp với xã', 3, 0),
    ('TINH_KHONG_MAP', 'Tỉnh thường trú không có trong danh mục', 4, 0),
    ('CCCD_THIEU_12_SO', 'Thiếu số định danh cá nhân 12 số', 5, 0),
    ('PHONE_LOI', 'Số điện thoại không hợp lệ', 6, 0),
    ('QUOC_TICH_LOI', 'Quốc tịch không có trong danh mục', 7, 0),
    ('NGAY_SINH_LOI', 'Ngày sinh không hợp lệ', 8, 0),
    ('DAN_TOC_LOI', 'Dân tộc không có trong danh mục', 9, 0);

UPDATE c360.bi_chat_luong_tong_quan
SET so_ban_ghi = CASE 
    WHEN ma_loi = 'XA_KHONG_MAP' THEN s.loi_xa_khong_map
    WHEN ma_loi = 'XA_MO_HO' THEN s.loi_xa_mo_ho
    WHEN ma_loi = 'TINH_LECH_XA' THEN s.loi_tinh_lech_xa
    WHEN ma_loi = 'TINH_KHONG_MAP' THEN s.loi_tinh_khong_map
    WHEN ma_loi = 'CCCD_THIEU_12_SO' THEN s.loi_cccd_thieu_12
    WHEN ma_loi = 'PHONE_LOI' THEN s.loi_phone
    WHEN ma_loi = 'QUOC_TICH_LOI' THEN s.loi_quoc_tich
    WHEN ma_loi = 'NGAY_SINH_LOI' THEN s.loi_ngay_sinh
    WHEN ma_loi = 'DAN_TOC_LOI' THEN s.loi_dan_toc
    ELSE 0
END
FROM (
    SELECT 
        COUNT(*) FILTER (WHERE position('XA_KHONG_MAP' in dq_flags) > 0) AS loi_xa_khong_map,
        COUNT(*) FILTER (WHERE position('XA_MO_HO' in dq_flags) > 0) AS loi_xa_mo_ho,
        COUNT(*) FILTER (WHERE position('TINH_LECH_XA' in dq_flags) > 0) AS loi_tinh_lech_xa,
        COUNT(*) FILTER (WHERE position('TINH_KHONG_MAP' in dq_flags) > 0) AS loi_tinh_khong_map,
        COUNT(*) FILTER (WHERE position('CCCD_THIEU_12_SO' in dq_flags) > 0) AS loi_cccd_thieu_12,
        COUNT(*) FILTER (WHERE position('PHONE_LOI' in dq_flags) > 0) AS loi_phone,
        COUNT(*) FILTER (WHERE position('QUOC_TICH_LOI' in dq_flags) > 0) AS loi_quoc_tich,
        COUNT(*) FILTER (WHERE position('NGAY_SINH_LOI' in dq_flags) > 0) AS loi_ngay_sinh,
        COUNT(*) FILTER (WHERE position('DAN_TOC_LOI' in dq_flags) > 0) AS loi_dan_toc
    FROM c360.thong_tin_ca_nhan
) s;

-- 2.2. Nạp bảng Chất lượng Dữ liệu theo Tỉnh
TRUNCATE TABLE c360.bi_chat_luong_theo_tinh;
INSERT INTO c360.bi_chat_luong_theo_tinh (
    ma_tinh, ten_tinh, tong_so_cong_dan, so_sach_hoan_toan, so_co_loi,
    loi_tinh_lech_xa, loi_xa_mo_ho, loi_ngay_sinh, loi_phone,
    loi_cccd_thieu_12, loi_xa_khong_map, loi_tinh_khong_map,
    loi_quoc_tich, loi_dan_toc
)
SELECT 
    COALESCE(ma_tinh, '00TTT') AS ma_tinh,
    COALESCE(MAX(ten_tinh), 'Chưa xác định') AS ten_tinh,
    COUNT(*) AS tong_so_cong_dan,
    COUNT(*) FILTER (WHERE dq_flags IS NULL OR dq_flags = '') AS so_sach_hoan_toan,
    COUNT(*) FILTER (WHERE dq_flags IS NOT NULL AND dq_flags <> '') AS so_co_loi,
    COUNT(*) FILTER (WHERE position('TINH_LECH_XA' in dq_flags) > 0) AS loi_tinh_lech_xa,
    COUNT(*) FILTER (WHERE position('XA_MO_HO' in dq_flags) > 0) AS loi_xa_mo_ho,
    COUNT(*) FILTER (WHERE position('NGAY_SINH_LOI' in dq_flags) > 0) AS loi_ngay_sinh,
    COUNT(*) FILTER (WHERE position('PHONE_LOI' in dq_flags) > 0) AS loi_phone,
    COUNT(*) FILTER (WHERE position('CCCD_THIEU_12_SO' in dq_flags) > 0) AS loi_cccd_thieu_12,
    COUNT(*) FILTER (WHERE position('XA_KHONG_MAP' in dq_flags) > 0) AS loi_xa_khong_map,
    COUNT(*) FILTER (WHERE position('TINH_KHONG_MAP' in dq_flags) > 0) AS loi_tinh_khong_map,
    COUNT(*) FILTER (WHERE position('QUOC_TICH_LOI' in dq_flags) > 0) AS loi_quoc_tich,
    COUNT(*) FILTER (WHERE position('DAN_TOC_LOI' in dq_flags) > 0) AS loi_dan_toc
FROM c360.thong_tin_ca_nhan
GROUP BY COALESCE(ma_tinh, '00TTT');

ANALYZE c360.bi_kpi_tong_hop;
ANALYZE c360.bi_nhom_tuoi_gioi_tinh;
ANALYZE c360.bi_dan_toc_thieu_so;
ANALYZE c360.bi_dia_ban_tinh;
ANALYZE c360.bi_dia_ban_xa;
ANALYZE c360.bi_chat_luong_tong_quan;
ANALYZE c360.bi_chat_luong_theo_tinh;

