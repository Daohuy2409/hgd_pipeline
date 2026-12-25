-- =============================================================================
-- streaming_pipeline/sql/08_update_indexes_and_changelog.sql
-- CẬP NHẬT KIẾN TRÚC INDEX VÀ BẢNG CHANGE_LOG PHỤC VỤ API 4
-- =============================================================================

-- 1. Bảng c360.thong_tin_ca_nhan: Thiết lập fillfactor = 85 để hỗ trợ HOT Update
ALTER TABLE c360.thong_tin_ca_nhan SET (fillfactor = 85);

-- 2. Đảm bảo chỉ giữ đúng 4 Index cần thiết trên bảng chính:
--    2.1. PK ma_cd: thong_tin_ca_nhan_pkey (đã có)
--    2.2. Partial Index so_dinh_danh (đã có dạng partial WHERE so_dinh_danh IS NOT NULL)
--    2.3. Composite Index (ho_ten_unsigned, ngay_sinh): ix_c360_ttcn_hoten_ngaysinh (đã có)
--    2.4. Partial Index ma_cd_old (tạo mới):
CREATE INDEX IF NOT EXISTS ix_c360_ttcn_macd_old 
ON c360.thong_tin_ca_nhan (ma_cd_old) 
WHERE ma_cd_old IS NOT NULL;

-- 2.5. Xóa triệt để các index dư thừa nếu còn tồn tại
DROP INDEX IF EXISTS c360.ix_c360_ttcn_phone;
DROP INDEX IF EXISTS c360.ix_c360_ttcn_tinh_xa;
DROP INDEX IF EXISTS c360.ix_c360_ttcn_sync_date;

-- 3. Tạo bảng riêng c360.c360_change_log phục vụ phân trang con trỏ API 4
CREATE TABLE IF NOT EXISTS c360.c360_change_log (
    ma_cd       VARCHAR(30) PRIMARY KEY,
    thao_tac    CHAR(1) NOT NULL DEFAULT 'U' CHECK (thao_tac IN ('U', 'D')),
    sync_date   TIMESTAMP NOT NULL
);
ALTER TABLE c360.c360_change_log
    ADD COLUMN IF NOT EXISTS thao_tac CHAR(1) NOT NULL DEFAULT 'U';

-- Index composite (sync_date, ma_cd) để đạt Index-Only Scan khi phân trang
CREATE INDEX IF NOT EXISTS ix_c360_change_log_cursor 
ON c360.c360_change_log (sync_date ASC, ma_cd ASC);

