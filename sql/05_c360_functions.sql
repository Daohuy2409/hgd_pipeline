-- =============================================================================
-- streaming_pipeline/sql/05_c360_functions.sql
-- CÁC HÀM TIỆN ÍCH CHUẨN HÓA DỮ LIỆU C360 (IMMUTABLE PARALLEL SAFE)
-- =============================================================================

-- 1. Hàm kiểm tra và chuẩn hóa ngày sinh (YYYYMMDD, YYYYMM, YYYY hoặc NULL)
CREATE OR REPLACE FUNCTION c360.fn_validate_ngay_sinh(p_num NUMERIC)
RETURNS VARCHAR(10)
LANGUAGE plpgsql
IMMUTABLE PARALLEL SAFE
AS $func$
DECLARE
    v_str VARCHAR(20);
    v_year INT;
    v_month INT;
    v_dummy DATE;
BEGIN
    IF p_num IS NULL THEN
        RETURN NULL;
    END IF;
    v_str := p_num::TEXT;
    
    -- TH 8 chữ số
    IF v_str ~ '^[0-9]{8}$' THEN
        -- Năm YYYY0000
        IF v_str ~ '^[0-9]{4}0000$' THEN
            v_year := SUBSTRING(v_str, 1, 4)::INT;
            IF v_year BETWEEN 1900 AND 2026 THEN
                RETURN SUBSTRING(v_str, 1, 4);
            ELSE
                RETURN NULL;
            END IF;
        END IF;
        -- Tháng YYYYMM00
        IF v_str ~ '^[0-9]{4}[0-1][0-9]00$' THEN
            v_year := SUBSTRING(v_str, 1, 4)::INT;
            v_month := SUBSTRING(v_str, 5, 2)::INT;
            IF v_year BETWEEN 1900 AND 2026 AND v_month BETWEEN 1 AND 12 THEN
                RETURN SUBSTRING(v_str, 1, 6);
            ELSE
                RETURN NULL;
            END IF;
        END IF;
        -- Ngày tháng năm đầy đủ
        BEGIN
            v_year := SUBSTRING(v_str, 1, 4)::INT;
            IF v_year BETWEEN 1900 AND 2026 THEN
                v_dummy := TO_DATE(v_str, 'YYYYMMDD');
                RETURN v_str;
            ELSE
                RETURN NULL;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            RETURN NULL;
        END;
    -- TH 6 chữ số YYYYMM
    ELSIF v_str ~ '^[0-9]{6}$' THEN
        v_year := SUBSTRING(v_str, 1, 4)::INT;
        v_month := SUBSTRING(v_str, 5, 2)::INT;
        IF v_year BETWEEN 1900 AND 2026 AND v_month BETWEEN 1 AND 12 THEN
            RETURN v_str;
        ELSE
            RETURN NULL;
        END IF;
    -- TH 4 chữ số YYYY
    ELSIF v_str ~ '^[0-9]{4}$' THEN
        v_year := v_str::INT;
        IF v_year BETWEEN 1900 AND 2026 THEN
            RETURN v_str;
        ELSE
            RETURN NULL;
        END IF;
    END IF;

    RETURN NULL;
END;
$func$;

-- 2. Hàm chuẩn hóa số điện thoại
CREATE OR REPLACE FUNCTION c360.fn_normalize_phone(p_phone VARCHAR)
RETURNS VARCHAR(20)
LANGUAGE plpgsql
IMMUTABLE PARALLEL SAFE
AS $func$
DECLARE
    v_clean VARCHAR(50);
BEGIN
    IF p_phone IS NULL THEN
        RETURN NULL;
    END IF;
    v_clean := REGEXP_REPLACE(p_phone, '\D', '', 'g');
    
    -- Xử lý các dạng đầu số
    IF v_clean ~ '^840[0-9]{9}$' THEN
        RETURN '0' || SUBSTRING(v_clean, 4);
    ELSIF v_clean ~ '^84[0-9]{9}$' THEN
        RETURN '0' || SUBSTRING(v_clean, 3);
    ELSIF v_clean ~ '^[1-9][0-9]{8}$' THEN
        RETURN '0' || v_clean;
    ELSIF v_clean ~ '^0[0-9]{9}$' THEN
        RETURN v_clean;
    ELSE
        RETURN NULL;
    END IF;
END;
$func$;

-- 3. Hàm chuẩn hóa số định danh (Ưu tiên CCCD 12 số, sau đó CMTND)
CREATE OR REPLACE FUNCTION c360.fn_normalize_so_dinh_danh(p_cccd VARCHAR, p_cmtnd VARCHAR)
RETURNS VARCHAR(12)
LANGUAGE plpgsql
IMMUTABLE PARALLEL SAFE
AS $func$
DECLARE
    v_clean VARCHAR(50);
BEGIN
    IF p_cccd IS NOT NULL THEN
        v_clean := REGEXP_REPLACE(p_cccd, '\D', '', 'g');
        IF LENGTH(v_clean) = 12 THEN
            RETURN v_clean;
        END IF;
    END IF;
    IF p_cmtnd IS NOT NULL THEN
        v_clean := REGEXP_REPLACE(p_cmtnd, '\D', '', 'g');
        IF LENGTH(v_clean) = 12 THEN
            RETURN v_clean;
        END IF;
    END IF;
    RETURN NULL;
END;
$func$;

