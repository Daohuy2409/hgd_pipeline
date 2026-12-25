-- =============================================================================
-- streaming_pipeline/sql/06_trigger_mirror_queue.sql
-- TRIGGER BẮT BIẾN ĐỘNG TỪ MIRROR.VSS_HO_GD_NHANKHAU ĐẨY VÀO C360_CHANGE_QUEUE
-- =============================================================================

CREATE OR REPLACE FUNCTION c360.trg_mirror_nhankhau_queue_fn()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- 1. Xử lý INSERT
    IF (TG_OP = 'INSERT') THEN
        IF NEW.ma_cd IS NOT NULL THEN
            INSERT INTO c360.c360_change_queue(ma_cd, thao_tac)
            VALUES (NEW.ma_cd, 'I');
        END IF;
        RETURN NEW;

    -- 2. Xử lý UPDATE
    ELSIF (TG_OP = 'UPDATE') THEN
        -- Trường hợp đặc biệt: đổi mã công dân (UPDATE ma_cd)
        IF OLD.ma_cd IS DISTINCT FROM NEW.ma_cd THEN
            -- Đẩy mã cũ với thao tác 'D' để C360 dọn dẹp mã cũ
            IF OLD.ma_cd IS NOT NULL THEN
                INSERT INTO c360.c360_change_queue(ma_cd, thao_tac)
                VALUES (OLD.ma_cd, 'D');
            END IF;
            -- Đẩy mã mới với thao tác 'U' để C360 nạp/cập nhật mã mới
            IF NEW.ma_cd IS NOT NULL THEN
                INSERT INTO c360.c360_change_queue(ma_cd, thao_tac)
                VALUES (NEW.ma_cd, 'U');
            END IF;
        ELSE
            -- Trường hợp UPDATE thông thường các cột nghiệp vụ
            IF NEW.ma_cd IS NOT NULL THEN
                INSERT INTO c360.c360_change_queue(ma_cd, thao_tac)
                VALUES (NEW.ma_cd, 'U');
            END IF;
        END IF;
        RETURN NEW;

    -- 3. Xử lý DELETE
    ELSIF (TG_OP = 'DELETE') THEN
        IF OLD.ma_cd IS NOT NULL THEN
            INSERT INTO c360.c360_change_queue(ma_cd, thao_tac)
            VALUES (OLD.ma_cd, 'D');
        END IF;
        RETURN OLD;
    END IF;

    RETURN NULL;
END;
$$;

-- Tạo Trigger trên bảng mirror.vss_ho_gd_nhankhau (mặc định chưa bật hoặc bật tùy cờ)
DROP TRIGGER IF EXISTS trg_mirror_nhankhau_queue ON mirror.vss_ho_gd_nhankhau;
CREATE TRIGGER trg_mirror_nhankhau_queue
AFTER INSERT OR UPDATE OR DELETE ON mirror.vss_ho_gd_nhankhau
FOR EACH ROW
EXECUTE FUNCTION c360.trg_mirror_nhankhau_queue_fn();

