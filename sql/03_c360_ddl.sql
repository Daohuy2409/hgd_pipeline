-- =============================================================================
-- streaming_pipeline/sql/03_c360_ddl.sql
-- THIẾT KẾ DDL VÙNG CHUẨN HÓA C360 (GOLD LAYER - SCHEMA C360)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS c360;

-- -----------------------------------------------------------------------------
-- 1. BA BẢNG TRA CỨU PHẲNG (LOOKUP MAPS)
-- -----------------------------------------------------------------------------

-- 1.1. Bảng Map Địa bàn hành chính (Tỉnh / Xã sau sáp nhập 2025)
DROP TABLE IF EXISTS c360.c360_map_dbhc CASCADE;
CREATE TABLE c360.c360_map_dbhc (
    cap_dbhc          VARCHAR(10) NOT NULL, -- 'TINH' hoặc 'XA'
    ma_dbhc_goc       VARCHAR(10) NOT NULL, -- Mã cũ / mã nhập trên hồ sơ (vd: '00013', '4', '01TTT', '01')
    ma_dbhc_moi       VARCHAR(10),          -- Mã chuẩn hiện hành sau sáp nhập (vd: '00004', '001')
    ten_dbhc_moi      VARCHAR(250),         -- Tên chuẩn hiện hành (vd: 'Phường Ba Đình', 'Thành phố Hà Nội')
    ma_tinh_moi       VARCHAR(10),          -- Mã tỉnh trực thuộc chuẩn (để đối chiếu Tỉnh lệch Xã)
    loai_map          VARCHAR(20) NOT NULL, -- 'HIEN_HANH', 'SAP_NHAP', 'MO_HO'
    CONSTRAINT pk_c360_map_dbhc PRIMARY KEY (cap_dbhc, ma_dbhc_goc)
);
CREATE INDEX ix_c360_map_dbhc_moi ON c360.c360_map_dbhc(cap_dbhc, ma_dbhc_moi);

-- 1.2. Bảng Map Quốc tịch (Phẳng hóa mã chữ 'VN' và ID số '233')
DROP TABLE IF EXISTS c360.c360_map_quoc_tich CASCADE;
CREATE TABLE c360.c360_map_quoc_tich (
    lookup_key        VARCHAR(10) PRIMARY KEY, -- 'VN', '233', 'US', 'KR'...
    ma_quoc_tich      VARCHAR(10) NOT NULL,    -- 'VN', 'US'...
    ten_quoc_tich     VARCHAR(100) NOT NULL
);

-- 1.3. Bảng Map Dân tộc (Map cả ID lịch sử 1..54 và ID hiện hành 171..250)
DROP TABLE IF EXISTS c360.c360_map_dantoc CASCADE;
CREATE TABLE c360.c360_map_dantoc (
    dm_dan_toc_id     BIGINT PRIMARY KEY,      -- ID số từ nguồn (1, 171...)
    ma_dan_toc        VARCHAR(10) NOT NULL,    -- Mã chuẩn (vd: '01')
    ten_dan_toc       VARCHAR(100) NOT NULL    -- Tên dân tộc (vd: 'Kinh')
);

-- -----------------------------------------------------------------------------
-- 2. BẢNG VÀNG ĐÍCH CHÍNH: c360.thong_tin_ca_nhan (Mỗi công dân duy nhất 1 dòng)
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS c360.thong_tin_ca_nhan CASCADE;
CREATE TABLE c360.thong_tin_ca_nhan (
    -- Định danh công dân
    ma_cd                    VARCHAR(30) PRIMARY KEY,      -- Mã công dân / Mã số BHXH duy nhất
    ma_cd_old                VARCHAR(30),                  -- Mã cũ trước khi đổi/gộp mã
    so_dinh_danh             VARCHAR(12),                  -- Số định danh chuẩn 12 chữ số

    -- Thông tin cá nhân chuẩn hóa
    ho_ten                   VARCHAR(250),                 -- Họ tên đã cắt khoảng trắng thừa
    ho_ten_unsigned          VARCHAR(250),                 -- Họ tên không dấu viết hoa (tìm kiếm)
    gioi_tinh                CHAR(1),                      -- '1' (Nam), '2' (Nữ)
    ngay_sinh                VARCHAR(10),                  -- 'YYYYMMDD', 'YYYYMM', 'YYYY' hoặc NULL
    noi_sinh                 VARCHAR(250),
    noi_ks                   VARCHAR(250),
    so_giay_ks               VARCHAR(50),
    xac_thuc_bca             NUMERIC(2,0),
    phone_number             VARCHAR(20),                  -- SĐT chuẩn 10 chữ số (đầu số '0')
    email_acc                VARCHAR(50),

    -- Địa chỉ hành chính sau sáp nhập 2025 (Ưu tiên suy từ Xã)
    ma_tinh                  VARCHAR(10),                  -- Mã tỉnh chuẩn 3 số (vd: '001')
    ten_tinh                 VARCHAR(250),
    ma_xa                    VARCHAR(10),                  -- Mã xã chuẩn 5 số (vd: '00004')
    ten_xa                   VARCHAR(250),
    dia_chi_day_du           VARCHAR(500),

    -- Dân tộc & Quốc tịch chuẩn hóa
    ma_quoc_tich             VARCHAR(10),                  -- 'VN'
    ten_quoc_tich            VARCHAR(100),                 -- 'Việt Nam'
    ma_dan_toc               VARCHAR(10),                  -- '01'
    ten_dan_toc              VARCHAR(100),                 -- 'Kinh'

    -- Thông tin hộ gia đình mới nhất (Snapshot của hộ mới nhất)
    ma_ho_gd_moi_nhat        VARCHAR(30),
    qh_chu_ho                VARCHAR(2),
    ischu_ho                 CHAR(1),
    modify_date_moi_nhat     TIMESTAMP,

    -- Các cột dữ liệu gốc đối soát (Audit Trail)
    so_cccd_goc              VARCHAR(50),
    so_cmtnd_goc             VARCHAR(50),
    ngay_sinh_goc            NUMERIC(10,0),
    phone_number_goc         VARCHAR(50),
    ma_tinh_goc              VARCHAR(10),
    ma_xa_goc                VARCHAR(10),
    quoc_tich_goc            VARCHAR(10),
    dm_dan_toc_id_goc        BIGINT,

    -- Cờ kiểm soát chất lượng dữ liệu (Data Quality Flags)
    dq_flags                 TEXT,                         -- 'TINH_LECH_XA;NGAY_SINH_LOI...' hoặc NULL
    sync_date                TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
) WITH (fillfactor = 85);

COMMENT ON TABLE c360.thong_tin_ca_nhan IS 'Bảng vàng thông tin cá nhân C360 (1 công dân = 1 dòng duy nhất đang hiệu lực).';

-- 4 Index tối ưu cho thong_tin_ca_nhan (Bảo toàn HOT Update & phục vụ API tra cứu):
-- 1. PK ma_cd (đã có từ bảng)
-- 2. Partial Index so_dinh_danh (API 1, 2 tra cứu theo CCCD 12 số)
CREATE INDEX IF NOT EXISTS ix_c360_ttcn_so_dinh_danh 
ON c360.thong_tin_ca_nhan (so_dinh_danh) 
WHERE so_dinh_danh IS NOT NULL;

-- 3. Composite Index họ tên + ngày sinh (API 3 tìm kiếm)
CREATE INDEX IF NOT EXISTS ix_c360_ttcn_hoten_ngaysinh 
ON c360.thong_tin_ca_nhan (ho_ten_unsigned, ngay_sinh);

-- 4. Partial Index ma_cd_old (API 1, 2 tra cứu mã BHXH cũ)
CREATE INDEX IF NOT EXISTS ix_c360_ttcn_macd_old 
ON c360.thong_tin_ca_nhan (ma_cd_old) 
WHERE ma_cd_old IS NOT NULL;

-- Bảng riêng change_log phục vụ phân trang con trỏ (API 4):
DROP TABLE IF EXISTS c360.c360_change_log CASCADE;
CREATE TABLE c360.c360_change_log (
    ma_cd       VARCHAR(30) PRIMARY KEY,
    thao_tac    CHAR(1) NOT NULL DEFAULT 'U' CHECK (thao_tac IN ('U', 'D')), -- 'U': Upsert/Active, 'D': Tombstone xóa cứng
    sync_date   TIMESTAMP NOT NULL
);
CREATE INDEX ix_c360_change_log_cursor ON c360.c360_change_log (sync_date ASC, ma_cd ASC);

-- -----------------------------------------------------------------------------
-- 3. BỘ BA BẢNG ĐIỀU KHIỂN & HÀNG ĐỢI NEAR REAL-TIME
-- -----------------------------------------------------------------------------

-- 3.1. Hàng đợi lưu khóa ma_cd thay đổi
DROP TABLE IF EXISTS c360.c360_change_queue CASCADE;
CREATE TABLE c360.c360_change_queue (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ma_cd             VARCHAR(30) NOT NULL,
    thao_tac          CHAR(1) NOT NULL,         -- 'I' (Insert), 'U' (Update), 'D' (Delete / Mã cũ)
    thoi_diem         TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL
);
CREATE INDEX ix_c360_change_queue_macd ON c360.c360_change_queue(ma_cd);

-- 3.2. Bảng cờ điều khiển đồng bộ (Khóa Full Load / Near Real-time)
DROP TABLE IF EXISTS c360.c360_sync_control CASCADE;
CREATE TABLE c360.c360_sync_control (
    job_name          VARCHAR(50) PRIMARY KEY,
    tam_dung          CHAR(1) DEFAULT 'N' NOT NULL CHECK (tam_dung IN ('Y', 'N')),
    lan_chay_cuoi     TIMESTAMP,
    id_da_xu_ly       BIGINT,
    ghi_chu           VARCHAR(500)
);
INSERT INTO c360.c360_sync_control (job_name, tam_dung, ghi_chu)
VALUES ('C360_THONG_TIN_CA_NHAN', 'N', 'Sẵn sàng đồng bộ')
ON CONFLICT (job_name) DO NOTHING;

-- 3.3. Bảng nhật ký xử lý từng lô theo phút
DROP TABLE IF EXISTS c360.c360_sync_log CASCADE;
CREATE TABLE c360.c360_sync_log (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bat_dau           TIMESTAMP NOT NULL,
    ket_thuc          TIMESTAMP,
    id_cat            BIGINT,
    so_khoa           INT DEFAULT 0,
    so_merge          INT DEFAULT 0,
    so_xoa            INT DEFAULT 0,
    thoi_gian_ms      NUMERIC(10,2),
    loi               TEXT
);
CREATE INDEX ix_c360_sync_log_batdau ON c360.c360_sync_log(bat_dau);
