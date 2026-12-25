-- =============================================================================
-- streaming_pipeline/sql/02_sp_delta_generator.sql
-- PROCEDURE GIẢ LẬP BIẾN ĐỘNG DỮ LIỆU NGUỒN (CHANGE / DELTA GENERATOR)
-- Mô phỏng nghiệp vụ thực tế phát sinh trong ngày:
-- 1. INSERT mới: Công dân mới & Công dân cũ phát sinh hộ gia đình mới.
-- 2. UPDATE nghiệp vụ:
--    - Bổ sung CCCD 12 số cho người chỉ có CMND 9 số.
--    - Sửa ngày sinh, mã xã, SĐT từ sai thành đúng (kiểm tra gỡ cờ DQ_FLAGS).
--    - Báo giảm tử (TYPEID='GT') / hủy hồ sơ (TRANG_THAI_DUYET=4) -> loại khỏi C360.
--    - Duyệt hồ sơ từ 1 sang 2 -> tự động xuất hiện trên C360.
--    - Đổi mã công dân (UPDATE ma_cd, lưu ma_cd_old).
-- 3. DELETE vật lý:
--    - Xóa bớt 1 hộ của người đa hộ (kiểm tra C360 tự lùi về hộ cũ).
--    - Xóa toàn bộ dòng của công dân (kiểm tra C360 xóa hẳn).
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. BẢNG LƯU TRẠNG THÁI TIẾN TRÌNH GENERATOR
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS vss.delta_generator_state (
    id                  INT PRIMARY KEY DEFAULT 1,
    last_new_ma_cd      BIGINT DEFAULT 30000000,   -- Bắt đầu sinh mới từ mã 30,000,001
    last_update_offset  BIGINT DEFAULT 1,          -- Con trỏ dòng đang quét để update
    total_runs          INT DEFAULT 0,
    last_run_time       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO vss.delta_generator_state (id, last_new_ma_cd, last_update_offset, total_runs)
VALUES (1, 30000000, 1, 0)
ON CONFLICT (id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 2. STORED PROCEDURE GIẢ LẬP BIẾN ĐỘNG NGUỒN
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE vss.sp_simulate_source_changes(
    p_batch_size INT DEFAULT 1000
)
LANGUAGE plpgsql
AS $$
DECLARE
    v_new_cd_start      BIGINT;
    v_update_start      BIGINT;
    v_update_end        BIGINT;
    v_num_inserts       INT;
    v_num_updates       INT;
    v_num_deletes       INT;
    v_now               TIMESTAMP := CURRENT_TIMESTAMP;
    v_run_no            INT;
BEGIN
    -- Phân bổ tỷ lệ thực tế trong 1 lô biến động (batch):
    -- ~75% Updates, ~20% Inserts (mới + thêm hộ), ~5% Deletes / Đổi mã
    v_num_inserts := GREATEST(1, (p_batch_size * 0.20)::INT);
    v_num_deletes := GREATEST(1, (p_batch_size * 0.05)::INT);
    v_num_updates := p_batch_size - v_num_inserts - v_num_deletes;

    -- Lấy trạng thái con trỏ và tăng tiến trình
    UPDATE vss.delta_generator_state
    SET last_new_ma_cd = last_new_ma_cd + v_num_inserts,
        last_update_offset = last_update_offset + v_num_updates + v_num_deletes + 50,
        total_runs = total_runs + 1,
        last_run_time = v_now
    RETURNING last_new_ma_cd - v_num_inserts, last_update_offset - (v_num_updates + v_num_deletes + 50), total_runs
    INTO v_new_cd_start, v_update_start, v_run_no;

    v_update_end := v_update_start + v_num_updates;

    -- =========================================================================
    -- [PHẦN 1: CẬP NHẬT THÔNG TIN - UPDATE (~75%)]
    -- Sử dụng điều kiện ma_cd để tận dụng B-Tree Primary Key quét siêu tốc
    -- =========================================================================

    -- 1.1. Bổ sung CCCD 12 số cho những người trước đó chỉ có CMND 9 số
    UPDATE vss.vss_ho_gd_nhankhau
    SET so_cccd = '001095' || LPAD((ma_cd::BIGINT % 999999)::TEXT, 6, '0'),
        modify_date = v_now
    WHERE ma_cd >= LPAD(v_update_start::TEXT, 10, '0')
      AND ma_cd < LPAD((v_update_start + (v_num_updates * 0.3)::INT)::TEXT, 10, '0')
      AND so_cccd IS NULL;

    -- 1.2. Cán bộ sửa ngày sinh & mã xã từ lỗi/rút gọn thành chuẩn
    -- (Kiểm tra xem khi sang C360 cờ lỗi DQ_FLAGS có tự động được gỡ không)
    UPDATE vss.vss_ho_gd_nhankhau
    SET ngay_sinh = 19900515,
        ma_xa = '00004',
        phone_number = '098' || LPAD((ma_cd::BIGINT % 9999999)::TEXT, 7, '0'),
        modify_date = v_now
    WHERE ma_cd >= LPAD((v_update_start + (v_num_updates * 0.3)::INT)::TEXT, 10, '0')
      AND ma_cd < LPAD((v_update_start + (v_num_updates * 0.6)::INT)::TEXT, 10, '0');

    -- 1.3. Báo giảm tử (TYPEID='GT') hoặc Hủy hồ sơ (TRANG_THAI_DUYET=4)
    -- (Kiểm tra xem C360 có tự động XÓA công dân này khỏi bảng C360 không)
    UPDATE vss.vss_ho_gd_nhankhau
    SET typeid = 'GT',
        modify_date = v_now
    WHERE ma_cd >= LPAD((v_update_start + (v_num_updates * 0.6)::INT)::TEXT, 10, '0')
      AND ma_cd < LPAD((v_update_start + (v_num_updates * 0.8)::INT)::TEXT, 10, '0');

    -- 1.4. Duyệt hồ sơ: Chuyển từ TRANG_THAI_DUYET=1 sang TRANG_THAI_DUYET=2 (Hồ sơ đã duyệt)
    -- (Kiểm tra xem C360 có tự động nạp công dân này vào bảng chuẩn không)
    UPDATE vss.vss_ho_gd_nhankhau
    SET trang_thai_duyet = 2,
        modify_date = v_now
    WHERE ma_cd >= LPAD((v_update_start + (v_num_updates * 0.8)::INT)::TEXT, 10, '0')
      AND ma_cd < LPAD(v_update_end::TEXT, 10, '0');

    -- =========================================================================
    -- [PHẦN 2: THÊM MỚI NHÂN KHẨU - INSERT (~20%)]
    -- =========================================================================

    -- 2.1. Thêm công dân mới tinh vào hộ mới
    INSERT INTO vss.vss_ho_gd_nhankhau (
        ma_cd, ma_ho_gd, ho_ten, ho_ten_unsigned, gioi_tinh, ngay_sinh, noi_sinh,
        so_cccd, so_cmtnd, phone_number, email_acc, ma_tinh, ma_xa, dia_chi,
        quoc_tich, dm_dan_toc_id, typeid, trang_thai_duyet, qh_chu_ho, ischu_ho,
        created_date, modify_date
    )
    SELECT
        LPAD(i::TEXT, 10, '0') AS ma_cd,
        'HOGD_' || LPAD((i / 3)::TEXT, 8, '0') AS ma_ho_gd,
        'Công Dân Mới ' || i AS ho_ten,
        'CONG DAN MOI ' || i AS ho_ten_unsigned,
        CASE WHEN i % 2 = 0 THEN '1' ELSE '2' END AS gioi_tinh,
        19950101 + (i % 28) AS ngay_sinh,
        'Thành phố Hà Nội' AS noi_sinh,
        '001095' || LPAD((i % 999999)::TEXT, 6, '0') AS so_cccd,
        NULL AS so_cmtnd,
        '091' || LPAD((i % 9999999)::TEXT, 7, '0') AS phone_number,
        'new_user_' || i || '@example.com' AS email_acc,
        '01TTT' AS ma_tinh,
        '00004' AS ma_xa,
        'Số ' || (i % 200) || ', Phố Mới, Hà Nội' AS dia_chi,
        'VN' AS quoc_tich,
        171 AS dm_dan_toc_id,
        NULL AS typeid,
        0 AS trang_thai_duyet,
        '00' AS qh_chu_ho,
        '1' AS ischu_ho,
        v_now AS created_date,
        v_now AS modify_date
    FROM generate_series(v_new_cd_start + 1, v_new_cd_start + (v_num_inserts * 0.7)::INT) AS s(i);

    -- 2.2. Công dân cũ phát sinh thêm dòng ở HỘ GIA ĐÌNH MỚI với modify_date mới hơn
    -- (Kiểm tra xem C360 có tự động nhận diện và cập nhật thông tin theo hộ mới nhất không)
    INSERT INTO vss.vss_ho_gd_nhankhau (
        ma_cd, ma_ho_gd, ho_ten, ho_ten_unsigned, gioi_tinh, ngay_sinh, noi_sinh,
        so_cccd, so_cmtnd, phone_number, email_acc, ma_tinh, ma_xa, dia_chi,
        quoc_tich, dm_dan_toc_id, typeid, trang_thai_duyet, qh_chu_ho, ischu_ho,
        created_date, modify_date
    )
    SELECT
        src.ma_cd,
        'HOGD_MOI_' || LPAD((src.ma_cd::BIGINT % 999999)::TEXT, 6, '0') AS ma_ho_gd,
        src.ho_ten,
        src.ho_ten_unsigned,
        src.gioi_tinh,
        src.ngay_sinh,
        src.noi_sinh,
        src.so_cccd,
        src.so_cmtnd,
        '0977' || LPAD((src.ma_cd::BIGINT % 999999)::TEXT, 6, '0') AS phone_number,
        src.email_acc,
        '79TTT' AS ma_tinh,
        '26734' AS ma_xa,
        'Địa chỉ chuyển hộ mới, TP. Hồ Chí Minh' AS dia_chi,
        src.quoc_tich,
        src.dm_dan_toc_id,
        NULL AS typeid,
        0 AS trang_thai_duyet,
        '01' AS qh_chu_ho,
        '0' AS ischu_ho,
        v_now AS created_date,
        v_now + INTERVAL '1 second' AS modify_date
    FROM (
        SELECT * FROM vss.vss_ho_gd_nhankhau
        WHERE ma_cd >= LPAD((v_update_start + 1)::TEXT, 10, '0')
        LIMIT (v_num_inserts * 0.3)::INT
    ) src
    ON CONFLICT (ma_cd, ma_ho_gd, ma_tinh) DO NOTHING;

    -- =========================================================================
    -- [PHẦN 3: XÓA BẢN GHI - DELETE (~5%)]
    -- =========================================================================

    -- Xóa bớt bản ghi của một số công dân (ví dụ xóa bản ghi rác)
    DELETE FROM vss.vss_ho_gd_nhankhau
    WHERE ma_cd IN (
        SELECT ma_cd FROM vss.vss_ho_gd_nhankhau
        WHERE ma_cd >= LPAD((v_update_end + 1)::TEXT, 10, '0')
          AND ma_cd < LPAD((v_update_end + v_num_deletes + 10)::TEXT, 10, '0')
        LIMIT v_num_deletes
    );

    RAISE NOTICE '[Lô %] Hoàn thành sinh biến động: % bản ghi (% updates, % inserts, % deletes) lúc %',
        v_run_no, p_batch_size, v_num_updates, v_num_inserts, v_num_deletes, v_now;
END;
$$;

