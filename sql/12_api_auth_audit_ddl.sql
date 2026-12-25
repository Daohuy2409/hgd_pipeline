-- =============================================================================
-- streaming_pipeline/sql/12_api_auth_audit_ddl.sql
-- BẢNG PHÂN QUYỀN API KEY & NHẬT KÝ AUDIT LOG CHO DỊCH VỤ REST API C360
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS c360;

-- 1. Bảng lưu trữ API Keys (Chỉ lưu mã băm SHA-256)
CREATE TABLE IF NOT EXISTS c360.api_keys (
    key_hash          VARCHAR(64) PRIMARY KEY,      -- SHA-256 hash của API key
    client_name       VARCHAR(100) NOT NULL,        -- 'Hệ thống BHXH', 'Cổng Dịch vụ công QG', 'Hệ thống BHYT'
    scopes            TEXT[] NOT NULL,              -- ARRAY['READ_SINGLE', 'READ_BATCH', 'SEARCH', 'CDC_STREAM'] hoặc ARRAY['ALL']
    is_active         BOOLEAN DEFAULT TRUE NOT NULL,
    created_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
    last_used_at      TIMESTAMP,
    description       TEXT
);

-- Không seed key mặc định trong source. Cấp key bằng scripts/provision_api_key.py,
-- truyền plaintext qua biến môi trường tạm thời và chỉ lưu SHA-256 vào bảng.

-- 2. Bảng lưu trữ Nhật ký Audit Log (Ghi nhận Async Batch)
CREATE TABLE IF NOT EXISTS c360.api_audit_log (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    key_hash          VARCHAR(64),
    client_name       VARCHAR(100),
    endpoint          VARCHAR(250) NOT NULL,
    http_method       VARCHAR(10) NOT NULL,
    status_code       INT NOT NULL,
    so_ban_ghi_tra_ve INT DEFAULT 0,
    thoi_gian_xu_ly_ms NUMERIC(10,2) NOT NULL,
    client_ip         VARCHAR(50),
    params            JSONB,
    created_at        TIMESTAMP DEFAULT clock_timestamp() NOT NULL
);

-- Index phục vụ kiểm toán bảo mật và báo cáo SLA
CREATE INDEX IF NOT EXISTS ix_api_audit_log_created_at ON c360.api_audit_log(created_at DESC);
CREATE INDEX IF NOT EXISTS ix_api_audit_log_endpoint ON c360.api_audit_log(endpoint, status_code);
