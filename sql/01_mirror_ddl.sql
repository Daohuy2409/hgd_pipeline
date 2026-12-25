-- =============================================================================
-- streaming_pipeline/sql/01_mirror_ddl.sql
-- THIẾT KẾ DDL VÙNG STAGING / MIRROR (CHẶNG 2: SCHEMA MIRROR)
-- Chuẩn hóa: Giữ nguyên 100% cột nguồn + DUY NHẤT cột SYNC_DATE + BẢNG CHECKPOINT
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS mirror;

-- -----------------------------------------------------------------------------
-- 1. BẢNG PHẲNG STAGING NHÂN KHẨU (mirror.vss_ho_gd_nhankhau)
-- Lưu ý: Chưa tạo Index ở bước này để tối ưu tốc độ nạp Full Load.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS mirror.vss_ho_gd_nhankhau CASCADE;

CREATE TABLE mirror.vss_ho_gd_nhankhau (
    -- 26 cột nghiệp vụ nguyên bản từ bảng nguồn vss.vss_ho_gd_nhankhau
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
    created_date             TIMESTAMP,
    modify_date              TIMESTAMP,

    -- Duy nhất 1 cột Metadata theo dõi thời điểm đồng bộ
    sync_date                TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);

COMMENT ON TABLE mirror.vss_ho_gd_nhankhau IS 'Mirror đầy đủ (không biến đổi) của vss.vss_ho_gd_nhankhau, nhận Full Load và CDC stream.';
COMMENT ON COLUMN mirror.vss_ho_gd_nhankhau.sync_date IS 'Thời điểm bản ghi được nạp hoặc cập nhật vào vùng mirror.';

-- -----------------------------------------------------------------------------
-- 2. BA BẢNG DANH MỤC Ở VÙNG STAGING
-- -----------------------------------------------------------------------------

-- 2.1. Danh mục Quốc tịch
DROP TABLE IF EXISTS mirror.vss_dm_quoc_tich CASCADE;
CREATE TABLE mirror.vss_dm_quoc_tich (
    id          BIGINT NOT NULL,
    ma          VARCHAR(10) NOT NULL,
    ten         VARCHAR(100) NOT NULL,
    sync_date   TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT pk_mirror_dm_quoc_tich PRIMARY KEY (id)
);

-- 2.2. Danh mục Dân tộc
DROP TABLE IF EXISTS mirror.vss_dm_dantoc CASCADE;
CREATE TABLE mirror.vss_dm_dantoc (
    id          BIGINT NOT NULL,
    ma          VARCHAR(10) NOT NULL,
    ten         VARCHAR(100) NOT NULL,
    ngay_hl     DATE NOT NULL,
    ngay_het_hl DATE,
    sync_date   TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT pk_mirror_dm_dantoc PRIMARY KEY (id)
);

-- 2.3. Danh mục Địa bàn hành chính (Tỉnh / Xã)
DROP TABLE IF EXISTS mirror.vss_dm_dbhc CASCADE;
CREATE TABLE mirror.vss_dm_dbhc (
    id                  BIGINT NOT NULL,
    ma_dbhc             VARCHAR(10),
    ma_cha              VARCHAR(10),
    ten                 VARCHAR(250),
    ngay_hieu_luc       TIMESTAMP,
    ngay_het_hieu_luc   TIMESTAMP,
    ma_dbhc_sn          VARCHAR(1000),
    status              VARCHAR(2),
    tinh_trang          VARCHAR(2),
    sync_date           TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_mirror_dm_dbhc_madbhc ON mirror.vss_dm_dbhc(ma_dbhc);
CREATE INDEX IF NOT EXISTS ix_mirror_dm_dbhc_macha ON mirror.vss_dm_dbhc(ma_cha);

-- -----------------------------------------------------------------------------
-- 3. BẢNG CHECKPOINT & NHẬT KÝ TIẾN ĐỘ FULL LOAD (mirror.full_load_checkpoint)
-- Phục vụ: Giám sát, đo lường tốc độ và Resume khi có sự cố
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mirror.full_load_checkpoint (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id            VARCHAR(50) NOT NULL,          -- Mã đợt nạp (vd: FULL_LOAD_20261110)
    target_table        VARCHAR(100) NOT NULL,         -- Tên bảng đích (vss_ho_gd_nhankhau, ...)
    partition_name      VARCHAR(100) NOT NULL,         -- Tên partition nguồn (vss_nhankhau_p_00_02, ...)
    status              VARCHAR(20) NOT NULL,          -- RUNNING, COMPLETED, FAILED
    rows_loaded         BIGINT DEFAULT 0,              -- Số dòng nạp thành công
    start_time          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    end_time            TIMESTAMP,
    duration_seconds    NUMERIC(10,2),
    error_message       TEXT
);

CREATE INDEX IF NOT EXISTS ix_full_load_cp_lookup 
ON mirror.full_load_checkpoint (batch_id, target_table, partition_name, status);

COMMENT ON TABLE mirror.full_load_checkpoint IS 'Bảng lưu vết tiến độ nạp Full Load theo từng partition để resume khi gặp sự cố.';
