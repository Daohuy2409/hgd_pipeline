-- =============================================================================
-- streaming_pipeline/sql/07_sp_c360_apply_queue.sql
-- STORED PROCEDURE XỬ LÝ HÀNG ĐỢI NEAR REAL-TIME (C360_APPLY_QUEUE)
-- Chạy định kỳ mỗi phút / trigger để cập nhật bảng c360.thong_tin_ca_nhan
-- =============================================================================

CREATE OR REPLACE PROCEDURE c360.sp_c360_apply_queue(p_batch_size INT DEFAULT 5000)
LANGUAGE plpgsql
AS $$
DECLARE
    v_tam_dung        CHAR(1);
    v_last_id         BIGINT := 0;
    v_cut_id          BIGINT := 0;
    v_start_ts        TIMESTAMP := clock_timestamp();
    v_end_ts          TIMESTAMP;
    v_key_count       INT := 0;
    v_upsert_count    INT := 0;
    v_delete_count    INT := 0;
    v_duration_ms     NUMERIC(10,2);
BEGIN
    -- 1. Kiểm tra trạng thái cờ điều khiển đồng bộ
    SELECT tam_dung, COALESCE(id_da_xu_ly, 0)
    INTO v_tam_dung, v_last_id
    FROM c360.c360_sync_control
    WHERE job_name = 'C360_THONG_TIN_CA_NHAN';

    IF v_tam_dung = 'Y' THEN
        -- Đang tạm dừng (ví dụ đang chạy Full Load), không xử lý queue
        RETURN;
    END IF;

    -- 2. Xác định mốc cắt v_cut_id an toàn theo batch
    SELECT MAX(id)
    INTO v_cut_id
    FROM (
        SELECT id
        FROM c360.c360_change_queue
        WHERE id > v_last_id
        ORDER BY id ASC
        LIMIT p_batch_size
    ) q;

    IF v_cut_id IS NULL OR v_cut_id <= v_last_id THEN
        -- Hàng đợi rỗng, không có thay đổi mới
        RETURN;
    END IF;

    -- 3. Tạo bảng tạm lưu danh sách duy nhất các ma_cd cần đồng bộ
    CREATE TEMP TABLE tmp_queue_keys ON COMMIT DROP AS
    SELECT DISTINCT ma_cd
    FROM c360.c360_change_queue
    WHERE id > v_last_id AND id <= v_cut_id;

    GET DIAGNOSTICS v_key_count = ROW_COUNT;
    IF v_key_count = 0 THEN
        UPDATE c360.c360_sync_control 
        SET lan_chay_cuoi = clock_timestamp(), id_da_xu_ly = v_cut_id
        WHERE job_name = 'C360_THONG_TIN_CA_NHAN';
        RETURN;
    END IF;

    -- 4. Bảng tạm chứa thông tin chuẩn hóa mới nhất của các ma_cd này
    CREATE TEMP TABLE tmp_latest_ranked ON COMMIT DROP AS
    WITH ranked AS (
        SELECT n.*,
               ROW_NUMBER() OVER (PARTITION BY n.ma_cd ORDER BY n.modify_date DESC) AS rn
        FROM mirror.vss_ho_gd_nhankhau n
        JOIN tmp_queue_keys k ON n.ma_cd = k.ma_cd
        WHERE (n.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR n.typeid IS NULL)
          AND (n.trang_thai_duyet IN (0, 2) OR n.trang_thai_duyet IS NULL)
    )
    SELECT 
        r.ma_cd,
        r.ma_cd_old,
        c360.fn_normalize_so_dinh_danh(r.so_cccd, r.so_cmtnd) AS so_dinh_danh,
        TRIM(REGEXP_REPLACE(r.ho_ten, '\s+', ' ', 'g')) AS ho_ten,
        UPPER(TRIM(REGEXP_REPLACE(r.ho_ten_unsigned, '\s+', ' ', 'g'))) AS ho_ten_unsigned,
        r.gioi_tinh,
        c360.fn_validate_ngay_sinh(r.ngay_sinh) AS ngay_sinh,
        r.noi_sinh,
        r.noi_ks,
        r.so_giay_ks,
        r.xac_thuc_bca,
        c360.fn_normalize_phone(r.phone_number) AS phone_number,
        r.email_acc,
        COALESCE(mx.ma_tinh_moi, mt.ma_tinh_moi) AS ma_tinh,
        COALESCE(mt_xa.ten_dbhc_moi, mt.ten_dbhc_moi) AS ten_tinh,
        mx.ma_dbhc_moi AS ma_xa,
        mx.ten_dbhc_moi AS ten_xa,
        r.dia_chi AS dia_chi_day_du,
        mq.ma_quoc_tich,
        mq.ten_quoc_tich,
        md.ma_dan_toc,
        md.ten_dan_toc,
        r.ma_ho_gd AS ma_ho_gd_moi_nhat,
        r.qh_chu_ho,
        r.ischu_ho,
        r.modify_date AS modify_date_moi_nhat,
        r.so_cccd AS so_cccd_goc,
        r.so_cmtnd AS so_cmtnd_goc,
        r.ngay_sinh AS ngay_sinh_goc,
        r.phone_number AS phone_number_goc,
        r.ma_tinh AS ma_tinh_goc,
        r.ma_xa AS ma_xa_goc,
        r.quoc_tich AS quoc_tich_goc,
        r.dm_dan_toc_id AS dm_dan_toc_id_goc,
        NULLIF(ARRAY_TO_STRING(ARRAY[
            CASE WHEN mx.ma_tinh_moi IS NOT NULL AND mt.ma_tinh_moi IS NOT NULL AND mx.ma_tinh_moi <> mt.ma_tinh_moi THEN 'TINH_LECH_XA' END,
            CASE WHEN mx.loai_map = 'MO_HO' THEN 'XA_MO_HO' END,
            CASE WHEN r.ma_xa IS NOT NULL AND mx.ma_dbhc_goc IS NULL THEN 'XA_KHONG_MAP' END,
            CASE WHEN r.ma_tinh IS NOT NULL AND mt.ma_dbhc_goc IS NULL AND mx.ma_tinh_moi IS NULL THEN 'TINH_KHONG_MAP' END,
            CASE WHEN r.ngay_sinh IS NOT NULL AND c360.fn_validate_ngay_sinh(r.ngay_sinh) IS NULL THEN 'NGAY_SINH_LOI' END,
            CASE WHEN r.phone_number IS NOT NULL AND c360.fn_normalize_phone(r.phone_number) IS NULL THEN 'PHONE_LOI' END,
            CASE WHEN c360.fn_normalize_so_dinh_danh(r.so_cccd, r.so_cmtnd) IS NULL THEN 'CCCD_THIEU_12_SO' END,
            CASE WHEN r.quoc_tich IS NOT NULL AND mq.lookup_key IS NULL THEN 'QUOC_TICH_LOI' END,
            CASE WHEN r.dm_dan_toc_id IS NOT NULL AND md.dm_dan_toc_id IS NULL THEN 'DAN_TOC_LOI' END
        ], ';'), '') AS dq_flags,
        clock_timestamp() AS sync_date
    FROM ranked r
    LEFT JOIN c360.c360_map_dbhc mx ON mx.cap_dbhc = 'XA' AND mx.ma_dbhc_goc = r.ma_xa
    LEFT JOIN c360.c360_map_dbhc mt ON mt.cap_dbhc = 'TINH' AND mt.ma_dbhc_goc = r.ma_tinh
    LEFT JOIN c360.c360_map_dbhc mt_xa ON mt_xa.cap_dbhc = 'TINH' AND mt_xa.ma_dbhc_goc = mx.ma_tinh_moi
    LEFT JOIN c360.c360_map_quoc_tich mq ON mq.lookup_key = UPPER(TRIM(r.quoc_tich))
    LEFT JOIN c360.c360_map_dantoc md ON md.dm_dan_toc_id = r.dm_dan_toc_id
    WHERE r.rn = 1;

    -- 5. Thực hiện UPSERT các bản ghi hợp lệ vào c360.thong_tin_ca_nhan
    INSERT INTO c360.thong_tin_ca_nhan (
        ma_cd, ma_cd_old, so_dinh_danh,
        ho_ten, ho_ten_unsigned, gioi_tinh, ngay_sinh,
        noi_sinh, noi_ks, so_giay_ks, xac_thuc_bca,
        phone_number, email_acc,
        ma_tinh, ten_tinh, ma_xa, ten_xa, dia_chi_day_du,
        ma_quoc_tich, ten_quoc_tich, ma_dan_toc, ten_dan_toc,
        ma_ho_gd_moi_nhat, qh_chu_ho, ischu_ho, modify_date_moi_nhat,
        so_cccd_goc, so_cmtnd_goc, ngay_sinh_goc, phone_number_goc,
        ma_tinh_goc, ma_xa_goc, quoc_tich_goc, dm_dan_toc_id_goc,
        dq_flags, sync_date
    )
    SELECT * FROM tmp_latest_ranked
    ON CONFLICT (ma_cd) DO UPDATE SET
        ma_cd_old            = EXCLUDED.ma_cd_old,
        so_dinh_danh         = EXCLUDED.so_dinh_danh,
        ho_ten               = EXCLUDED.ho_ten,
        ho_ten_unsigned      = EXCLUDED.ho_ten_unsigned,
        gioi_tinh            = EXCLUDED.gioi_tinh,
        ngay_sinh            = EXCLUDED.ngay_sinh,
        noi_sinh             = EXCLUDED.noi_sinh,
        noi_ks               = EXCLUDED.noi_ks,
        so_giay_ks           = EXCLUDED.so_giay_ks,
        xac_thuc_bca         = EXCLUDED.xac_thuc_bca,
        phone_number         = EXCLUDED.phone_number,
        email_acc            = EXCLUDED.email_acc,
        ma_tinh              = EXCLUDED.ma_tinh,
        ten_tinh             = EXCLUDED.ten_tinh,
        ma_xa                = EXCLUDED.ma_xa,
        ten_xa               = EXCLUDED.ten_xa,
        dia_chi_day_du       = EXCLUDED.dia_chi_day_du,
        ma_quoc_tich         = EXCLUDED.ma_quoc_tich,
        ten_quoc_tich        = EXCLUDED.ten_quoc_tich,
        ma_dan_toc           = EXCLUDED.ma_dan_toc,
        ten_dan_toc          = EXCLUDED.ten_dan_toc,
        ma_ho_gd_moi_nhat    = EXCLUDED.ma_ho_gd_moi_nhat,
        qh_chu_ho            = EXCLUDED.qh_chu_ho,
        ischu_ho             = EXCLUDED.ischu_ho,
        modify_date_moi_nhat = EXCLUDED.modify_date_moi_nhat,
        so_cccd_goc          = EXCLUDED.so_cccd_goc,
        so_cmtnd_goc         = EXCLUDED.so_cmtnd_goc,
        ngay_sinh_goc        = EXCLUDED.ngay_sinh_goc,
        phone_number_goc     = EXCLUDED.phone_number_goc,
        ma_tinh_goc          = EXCLUDED.ma_tinh_goc,
        ma_xa_goc            = EXCLUDED.ma_xa_goc,
        quoc_tich_goc        = EXCLUDED.quoc_tich_goc,
        dm_dan_toc_id_goc    = EXCLUDED.dm_dan_toc_id_goc,
        dq_flags             = EXCLUDED.dq_flags,
        sync_date            = EXCLUDED.sync_date;

    GET DIAGNOSTICS v_upsert_count = ROW_COUNT;

    -- 5.1. Đồng bộ sang bảng c360.c360_change_log phục vụ phân trang con trỏ API 4
    INSERT INTO c360.c360_change_log (ma_cd, sync_date)
    SELECT ma_cd, sync_date FROM tmp_latest_ranked
    ON CONFLICT (ma_cd) DO UPDATE 
    SET sync_date = EXCLUDED.sync_date;

    -- 5.2. Nếu công dân bị xóa khỏi C360 thì xóa luôn khỏi change_log (vì hồ sơ đã hủy/xóa, không còn dữ liệu để lấy)
    DELETE FROM c360.c360_change_log
    WHERE ma_cd IN (SELECT ma_cd FROM tmp_queue_keys)
      AND ma_cd NOT IN (SELECT ma_cd FROM tmp_latest_ranked);

    -- 6. Xóa khỏi c360.thong_tin_ca_nhan các ma_cd không còn bản ghi hợp lệ nào ở nguồn
    -- (Bao gồm: bị xóa hết hộ, hoặc chuyển trạng thái không hợp lệ TYPEID='GG'/TRANG_THAI_DUYET=4, hoặc mã cũ sau khi đổi ma_cd)
    DELETE FROM c360.thong_tin_ca_nhan
    WHERE ma_cd IN (SELECT ma_cd FROM tmp_queue_keys)
      AND ma_cd NOT IN (SELECT ma_cd FROM tmp_latest_ranked);

    GET DIAGNOSTICS v_delete_count = ROW_COUNT;

    -- 7. Dọn dẹp hàng đợi đã xử lý và cập nhật checkpoint
    DELETE FROM c360.c360_change_queue WHERE id <= v_cut_id;

    UPDATE c360.c360_sync_control
    SET lan_chay_cuoi = clock_timestamp(),
        id_da_xu_ly   = v_cut_id
    WHERE job_name = 'C360_THONG_TIN_CA_NHAN';

    -- 8. Ghi nhật ký xử lý
    v_end_ts := clock_timestamp();
    v_duration_ms := EXTRACT(EPOCH FROM (v_end_ts - v_start_ts)) * 1000;

    INSERT INTO c360.c360_sync_log (bat_dau, ket_thuc, id_cat, so_khoa, so_merge, so_xoa, thoi_gian_ms)
    VALUES (v_start_ts, v_end_ts, v_cut_id, v_key_count, v_upsert_count, v_delete_count, v_duration_ms);

END;
$$;

