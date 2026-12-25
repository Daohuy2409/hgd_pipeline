-- =============================================================================
-- streaming_pipeline/sql/09_bi_data_marts_ddl.sql
-- THIẾT KẾ CƠ SỞ DỮ LIỆU BI DATA MARTS & SUMMARY TABLES (PRE-AGGREGATED)
-- Phục vụ kết nối trực quan hóa Apache Superset / Metabase / PowerBI
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS c360;

-- -----------------------------------------------------------------------------
-- NHÓM 1: THỐNG KÊ NHÂN KHẨU & ĐỊNH DANH THEO ĐỊA BÀN
-- -----------------------------------------------------------------------------

-- 1.1. Bảng KPI tổng hợp (Scorecards & Biểu đồ Nhóm Dân tộc)
DROP TABLE IF EXISTS c360.bi_kpi_tong_hop CASCADE;
CREATE TABLE c360.bi_kpi_tong_hop (
    id                          INT PRIMARY KEY DEFAULT 1,
    tong_so_nguoi               BIGINT NOT NULL DEFAULT 0,
    
    -- Tình trạng giấy tờ định danh
    so_co_cccd_12               BIGINT NOT NULL DEFAULT 0,
    so_chi_co_cmnd_9            BIGINT NOT NULL DEFAULT 0,
    so_chua_co_dinh_danh        BIGINT NOT NULL DEFAULT 0,
    
    -- Cơ cấu dân tộc (Pie chart)
    so_kinh                     BIGINT NOT NULL DEFAULT 0,
    so_dan_toc_thieu_so         BIGINT NOT NULL DEFAULT 0,
    so_dan_toc_chua_xac_dinh    BIGINT NOT NULL DEFAULT 0,
    
    -- Giới tính
    so_nam                      BIGINT NOT NULL DEFAULT 0,
    so_nu                       BIGINT NOT NULL DEFAULT 0,
    so_gioi_tinh_khac           BIGINT NOT NULL DEFAULT 0,
    
    -- Chất lượng dữ liệu tổng quan
    so_sach_hoan_toan           BIGINT NOT NULL DEFAULT 0,
    so_co_loi                   BIGINT NOT NULL DEFAULT 0,
    
    updated_at                  TIMESTAMP WITHOUT TIME ZONE DEFAULT clock_timestamp()
);

-- 1.2. Bảng Phân bổ theo Nhóm tuổi & Giới tính (Grouped Bar Chart)
DROP TABLE IF EXISTS c360.bi_nhom_tuoi_gioi_tinh CASCADE;
CREATE TABLE c360.bi_nhom_tuoi_gioi_tinh (
    nhom_tuoi                   VARCHAR(50) PRIMARY KEY, -- '0. Không xác định', '1. Trẻ em (<15)', '2. Thanh niên (15-18)', '3. Tuổi lao động (19-60)', '4. Ngoài tuổi lao động (>60)'
    thu_tu                      INT NOT NULL,
    so_nam                      BIGINT NOT NULL DEFAULT 0,
    so_nu                       BIGINT NOT NULL DEFAULT 0,
    so_khac                     BIGINT NOT NULL DEFAULT 0,
    tong_so                     BIGINT NOT NULL DEFAULT 0
);

-- 1.3. Bảng Chi tiết Dân tộc thiểu số (Horizontal Bar Chart)
DROP TABLE IF EXISTS c360.bi_dan_toc_thieu_so CASCADE;
CREATE TABLE c360.bi_dan_toc_thieu_so (
    ma_dan_toc                  VARCHAR(20) PRIMARY KEY,
    ten_dan_toc                 VARCHAR(100) NOT NULL,
    so_nguoi                    BIGINT NOT NULL DEFAULT 0
);

-- 1.4. Bảng Dân số theo Tỉnh thường trú & Tỉnh gốc (Grouped Bar Chart)
DROP TABLE IF EXISTS c360.bi_dia_ban_tinh CASCADE;
CREATE TABLE c360.bi_dia_ban_tinh (
    ma_tinh                     VARCHAR(20) PRIMARY KEY,
    ten_tinh                    VARCHAR(100) NOT NULL,
    so_thuong_tru               BIGINT NOT NULL DEFAULT 0,
    so_tinh_goc                 BIGINT NOT NULL DEFAULT 0,
    so_co_cccd_12               BIGINT NOT NULL DEFAULT 0,
    so_chi_cmnd_9               BIGINT NOT NULL DEFAULT 0,
    so_chua_co_dd               BIGINT NOT NULL DEFAULT 0
);

-- 1.5. Bảng Dân số theo Xã/Phường sau sáp nhập 2025
DROP TABLE IF EXISTS c360.bi_dia_ban_xa CASCADE;
CREATE TABLE c360.bi_dia_ban_xa (
    ma_tinh                     VARCHAR(20) NOT NULL,
    ma_xa                       VARCHAR(20) NOT NULL,
    ten_xa                      VARCHAR(100) NOT NULL,
    so_cong_dan                 BIGINT NOT NULL DEFAULT 0,
    so_co_cccd_12               BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (ma_tinh, ma_xa)
);

-- -----------------------------------------------------------------------------
-- NHÓM 2: BÁO CÁO CHẤT LƯỢNG DỮ LIỆU (DATA QUALITY MARTS)
-- -----------------------------------------------------------------------------

-- 2.1. Bảng Thống kê 11 chỉ tiêu lỗi dữ liệu (Horizontal Bar Chart)
DROP TABLE IF EXISTS c360.bi_chat_luong_tong_quan CASCADE;
CREATE TABLE c360.bi_chat_luong_tong_quan (
    ma_loi                      VARCHAR(50) PRIMARY KEY,
    ten_loi                     VARCHAR(255) NOT NULL,
    thu_tu                      INT NOT NULL,
    so_ban_ghi                  BIGINT NOT NULL DEFAULT 0
);

-- 2.2. Bảng Xếp hạng Tỉnh theo Tỷ lệ dữ liệu bẩn / lỗi
DROP TABLE IF EXISTS c360.bi_chat_luong_theo_tinh CASCADE;
CREATE TABLE c360.bi_chat_luong_theo_tinh (
    ma_tinh                     VARCHAR(20) PRIMARY KEY,
    ten_tinh                    VARCHAR(100) NOT NULL,
    tong_so_cong_dan            BIGINT NOT NULL DEFAULT 0,
    so_sach_hoan_toan           BIGINT NOT NULL DEFAULT 0,
    so_co_loi                   BIGINT NOT NULL DEFAULT 0,
    loi_tinh_lech_xa            BIGINT NOT NULL DEFAULT 0,
    loi_xa_mo_ho                BIGINT NOT NULL DEFAULT 0,
    loi_ngay_sinh               BIGINT NOT NULL DEFAULT 0,
    loi_phone                   BIGINT NOT NULL DEFAULT 0,
    loi_cccd_thieu_12           BIGINT NOT NULL DEFAULT 0,
    loi_xa_khong_map            BIGINT NOT NULL DEFAULT 0,
    loi_tinh_khong_map          BIGINT NOT NULL DEFAULT 0,
    loi_quoc_tich               BIGINT NOT NULL DEFAULT 0,
    loi_dan_toc                 BIGINT NOT NULL DEFAULT 0
);

-- -----------------------------------------------------------------------------
-- NHÓM 3: GIÁM SÁT VẬN HÀNH ĐỒNG BỘ (SYNC & RECONCILIATION MONITORING)
-- (Dùng View trực tiếp từ bảng Log vì khối lượng nhỏ, Real-time 100% trong 0.5ms)
-- -----------------------------------------------------------------------------

-- 3.1. View giám sát tiến độ các mẻ Near Real-time (c360_sync_log)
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

