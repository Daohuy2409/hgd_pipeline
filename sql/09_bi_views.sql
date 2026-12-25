-- =============================================================================
-- streaming_pipeline/sql/09_bi_views.sql
-- THIẾT KẾ DATA MARTS & VIEWS PHỤC VỤ BI DASHBOARD (SUPERSET / METABASE / POWERBI)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS c360;

-- -----------------------------------------------------------------------------
-- NHÓM 1: THỐNG KÊ NHÂN KHẨU & ĐỊNH DANH THEO ĐỊA BÀN SÁP NHẬP
-- -----------------------------------------------------------------------------

-- 1.1. View tổng hợp nhân khẩu theo Tỉnh/Thành phố & Giới tính, Độ tuổi, Định danh
CREATE OR REPLACE VIEW c360.v_bi_demographics_province AS
SELECT 
    COALESCE(c.ma_tinh, 'KHAC') AS ma_tinh,
    COALESCE(c.ten_tinh, 'Chưa xác định') AS ten_tinh,
    COUNT(*) AS tong_so_cong_dan,
    
    -- Giới tính
    COUNT(*) FILTER (WHERE c.gioi_tinh = '1') AS so_nam,
    COUNT(*) FILTER (WHERE c.gioi_tinh = '2') AS so_nu,
    COUNT(*) FILTER (WHERE c.gioi_tinh NOT IN ('1', '2') OR c.gioi_tinh IS NULL) AS gioi_tinh_khac,

    -- Tình trạng giấy tờ định danh
    COUNT(*) FILTER (WHERE c.so_dinh_danh IS NOT NULL) AS co_cccd_12_so,
    COUNT(*) FILTER (WHERE c.so_dinh_danh IS NULL AND c.so_cmtnd_goc IS NOT NULL) AS chi_co_cmnd_9_so,
    COUNT(*) FILTER (WHERE c.so_dinh_danh IS NULL AND c.so_cmtnd_goc IS NULL) AS chua_co_dinh_danh,
    ROUND(COUNT(*) FILTER (WHERE c.so_dinh_danh IS NOT NULL)::NUMERIC / NULLIF(COUNT(*), 0) * 100, 2) AS ty_le_co_cccd_12_pct,

    -- Phân bổ nhóm tuổi (Dựa trên năm sinh nếu có)
    COUNT(*) FILTER (WHERE c.ngay_sinh IS NOT NULL AND (2026 - SUBSTRING(c.ngay_sinh, 1, 4)::INT) < 15) AS tuoi_duoi_15,
    COUNT(*) FILTER (WHERE c.ngay_sinh IS NOT NULL AND (2026 - SUBSTRING(c.ngay_sinh, 1, 4)::INT) BETWEEN 15 AND 35) AS tuoi_15_den_35,
    COUNT(*) FILTER (WHERE c.ngay_sinh IS NOT NULL AND (2026 - SUBSTRING(c.ngay_sinh, 1, 4)::INT) BETWEEN 36 AND 60) AS tuoi_36_den_60,
    COUNT(*) FILTER (WHERE c.ngay_sinh IS NOT NULL AND (2026 - SUBSTRING(c.ngay_sinh, 1, 4)::INT) > 60) AS tuoi_tren_60,
    COUNT(*) FILTER (WHERE c.ngay_sinh IS NULL) AS tuoi_chua_xac_dinh

FROM c360.thong_tin_ca_nhan c
GROUP BY c.ma_tinh, c.ten_tinh;

-- 1.2. View tổng hợp nhân khẩu theo Xã/Phường sau sáp nhập
CREATE OR REPLACE VIEW c360.v_bi_demographics_commune AS
SELECT 
    COALESCE(c.ma_tinh, 'KHAC') AS ma_tinh,
    COALESCE(c.ten_tinh, 'Chưa xác định') AS ten_tinh,
    COALESCE(c.ma_xa, 'KHAC') AS ma_xa,
    COALESCE(c.ten_xa, 'Chưa xác định') AS ten_xa,
    COUNT(*) AS tong_so_cong_dan,
    COUNT(*) FILTER (WHERE c.so_dinh_danh IS NOT NULL) AS co_cccd_12_so,
    ROUND(COUNT(*) FILTER (WHERE c.so_dinh_danh IS NOT NULL)::NUMERIC / NULLIF(COUNT(*), 0) * 100, 2) AS ty_le_co_cccd_12_pct
FROM c360.thong_tin_ca_nhan c
GROUP BY c.ma_tinh, c.ten_tinh, c.ma_xa, c.ten_xa;


-- -----------------------------------------------------------------------------
-- NHÓM 2: BÁO CÁO CHẤT LƯỢNG DỮ LIỆU (DATA QUALITY MARTS)
-- -----------------------------------------------------------------------------

-- 2.1. View phân tích tỷ lệ lỗi dữ liệu theo từng Tỉnh/Thành phố
CREATE OR REPLACE VIEW c360.v_bi_data_quality_by_province AS
SELECT 
    COALESCE(c.ma_tinh, 'KHAC') AS ma_tinh,
    COALESCE(c.ten_tinh, 'Chưa xác định') AS ten_tinh,
    COUNT(*) AS tong_so_cong_dan,
    
    -- Dữ liệu sạch
    COUNT(*) FILTER (WHERE c.dq_flags IS NULL OR c.dq_flags = '') AS so_sach_hoan_toan,
    ROUND(COUNT(*) FILTER (WHERE c.dq_flags IS NULL OR c.dq_flags = '')::NUMERIC / NULLIF(COUNT(*), 0) * 100, 2) AS ty_le_sach_pct,

    -- Dữ liệu có lỗi
    COUNT(*) FILTER (WHERE c.dq_flags IS NOT NULL AND c.dq_flags <> '') AS so_co_loi,
    ROUND(COUNT(*) FILTER (WHERE c.dq_flags IS NOT NULL AND c.dq_flags <> '')::NUMERIC / NULLIF(COUNT(*), 0) * 100, 2) AS ty_le_loi_pct,

    -- Chi tiết từng loại lỗi trong DQ_FLAGS
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%TINH_LECH_XA%') AS loi_tinh_lech_xa,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%XA_MO_HO%') AS loi_xa_mo_ho,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%NGAY_SINH_LOI%') AS loi_ngay_sinh,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%PHONE_LOI%') AS loi_so_dien_thoai,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%CCCD_THIEU_12_SO%') AS loi_thieu_cccd_12,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%XA_KHONG_MAP%') AS loi_xa_khong_map,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%TINH_KHONG_MAP%') AS loi_tinh_khong_map,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%QUOC_TICH_LOI%') AS loi_quoc_tich,
    COUNT(*) FILTER (WHERE c.dq_flags LIKE '%DAN_TOC_LOI%') AS loi_dan_toc

FROM c360.thong_tin_ca_nhan c
GROUP BY c.ma_tinh, c.ten_tinh;


-- -----------------------------------------------------------------------------
-- NHÓM 3: GIÁM SÁT VẬN HÀNH ĐỒNG BỘ (SYNC & RECONCILIATION MONITORING)
-- -----------------------------------------------------------------------------

-- 3.1. View giám sát tiến độ và hiệu năng các lô Near Real-time (c360_sync_log)
CREATE OR REPLACE VIEW c360.v_bi_sync_monitoring AS
SELECT 
    id,
    bat_dau,
    ket_thuc,
    so_khoa,
    so_merge,
    so_xoa,
    thoi_gian_ms,
    CASE WHEN loi IS NULL THEN 'THÀNH CÔNG' ELSE 'THẤT BẠI' END AS trang_thai,
    loi
FROM c360.c360_sync_log
ORDER BY bat_dau DESC;

-- 3.2. View giám sát lịch sử đối soát 3 tầng (c360_reconciliation_log)
CREATE OR REPLACE VIEW c360.v_bi_reconciliation_history AS
SELECT 
    id,
    run_time,
    mode,
    target_date,
    cnt_vss,
    cnt_mirror,
    diff_vss_mirror,
    cnt_mirror_eligible,
    cnt_c360_total,
    cnt_c360_unique,
    diff_mirror_c360,
    cnt_orphans,
    clean_records_pct,
    status,
    duration_sec,
    summary
FROM c360.c360_reconciliation_log
ORDER BY run_time DESC;

