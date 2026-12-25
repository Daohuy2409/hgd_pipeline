-- =============================================================================
-- streaming_pipeline/sql/11_sp_c360_apply_queue_bi_hook.sql
-- NÂNG CẤP STORED PROCEDURE sp_c360_apply_queue VỚI HOOK CẬP NHẬT VI SAI BI
-- Đảm bảo 7 bảng Data Marts cập nhật Real-time tức thì theo từng micro-batch (30s)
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

    -- [BI HOOK BƯỚC 1]: Lưu trạng thái CŨ (OLD) của các ma_cd biến động để tính delta vi sai
    CREATE TEMP TABLE tmp_old_c360 ON COMMIT DROP AS
    SELECT 
        c.ma_cd,
        c.gioi_tinh,
        c.ngay_sinh,
        c.so_dinh_danh,
        c.so_cmtnd_goc,
        c.ma_tinh,
        c.ten_tinh,
        c.ma_xa,
        c.ten_xa,
        c.ma_tinh_goc,
        c.ma_dan_toc,
        c.ten_dan_toc,
        c.dm_dan_toc_id_goc,
        c.dq_flags
    FROM c360.thong_tin_ca_nhan c
    JOIN tmp_queue_keys k ON c.ma_cd = k.ma_cd;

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

    -- 5. Cập nhật (MERGE/UPSERT) vào c360.thong_tin_ca_nhan
    INSERT INTO c360.thong_tin_ca_nhan (
        ma_cd, ma_cd_old, so_dinh_danh, ho_ten, ho_ten_unsigned,
        gioi_tinh, ngay_sinh, noi_sinh, noi_ks, so_giay_ks,
        xac_thuc_bca, phone_number, email_acc, ma_tinh, ten_tinh,
        ma_xa, ten_xa, dia_chi_day_du, ma_quoc_tich, ten_quoc_tich,
        ma_dan_toc, ten_dan_toc, ma_ho_gd_moi_nhat, qh_chu_ho,
        ischu_ho, modify_date_moi_nhat, so_cccd_goc, so_cmtnd_goc,
        ngay_sinh_goc, phone_number_goc, ma_tinh_goc, ma_xa_goc,
        quoc_tich_goc, dm_dan_toc_id_goc, dq_flags, sync_date
    )
    SELECT 
        ma_cd, ma_cd_old, so_dinh_danh, ho_ten, ho_ten_unsigned,
        gioi_tinh, ngay_sinh, noi_sinh, noi_ks, so_giay_ks,
        xac_thuc_bca, phone_number, email_acc, ma_tinh, ten_tinh,
        ma_xa, ten_xa, dia_chi_day_du, ma_quoc_tich, ten_quoc_tich,
        ma_dan_toc, ten_dan_toc, ma_ho_gd_moi_nhat, qh_chu_ho,
        ischu_ho, modify_date_moi_nhat, so_cccd_goc, so_cmtnd_goc,
        ngay_sinh_goc, phone_number_goc, ma_tinh_goc, ma_xa_goc,
        quoc_tich_goc, dm_dan_toc_id_goc, dq_flags, sync_date
    FROM tmp_latest_ranked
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
    INSERT INTO c360.c360_change_log (ma_cd, thao_tac, sync_date)
    SELECT ma_cd, 'U', sync_date FROM tmp_latest_ranked
    ON CONFLICT (ma_cd) DO UPDATE
    SET thao_tac  = 'U',
        sync_date = EXCLUDED.sync_date;

    -- Ghi nhận dấu xóa cứng (Tombstone 'D') cho các bản ghi thực sự bị xóa khỏi C360
    INSERT INTO c360.c360_change_log (ma_cd, thao_tac, sync_date)
    SELECT ma_cd, 'D', clock_timestamp()
    FROM tmp_old_c360
    WHERE ma_cd NOT IN (SELECT ma_cd FROM tmp_latest_ranked)
    ON CONFLICT (ma_cd) DO UPDATE
    SET thao_tac  = 'D',
        sync_date = EXCLUDED.sync_date;

    -- 6. Xóa khỏi c360.thong_tin_ca_nhan các ma_cd không còn bản ghi hợp lệ nào ở nguồn
    DELETE FROM c360.thong_tin_ca_nhan
    WHERE ma_cd IN (SELECT ma_cd FROM tmp_queue_keys)
      AND ma_cd NOT IN (SELECT ma_cd FROM tmp_latest_ranked);

    GET DIAGNOSTICS v_delete_count = ROW_COUNT;

    -- -------------------------------------------------------------------------
    -- [BI HOOK BƯỚC 2]: CẬP NHẬT VI SAI (DELTA MAINTENANCE) VÀO 7 BẢNG DATA MARTS
    -- Tính toán delta giữa tmp_latest_ranked (NEW) và tmp_old_c360 (OLD)
    -- Thao tác hoàn toàn trên bộ nhớ trong cùng 1 Transaction (chỉ ~5 mili-giây)
    -- -------------------------------------------------------------------------
    
    -- 1. Cập nhật Delta vào c360.bi_kpi_tong_hop
    UPDATE c360.bi_kpi_tong_hop
    SET 
        tong_so_nguoi = tong_so_nguoi 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE ma_cd NOT IN (SELECT ma_cd FROM tmp_old_c360))
            - (SELECT count(*) FROM tmp_old_c360 WHERE ma_cd NOT IN (SELECT ma_cd FROM tmp_latest_ranked)),
            
        so_co_cccd_12 = so_co_cccd_12 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE so_dinh_danh IS NOT NULL)
            - (SELECT count(*) FROM tmp_old_c360 WHERE so_dinh_danh IS NOT NULL),
            
        so_chi_co_cmnd_9 = so_chi_co_cmnd_9 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL)
            - (SELECT count(*) FROM tmp_old_c360 WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL),
            
        so_chua_co_dinh_danh = so_chua_co_dinh_danh 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL)
            - (SELECT count(*) FROM tmp_old_c360 WHERE so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL),
            
        so_kinh = so_kinh 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE ma_dan_toc = '01' OR dm_dan_toc_id_goc = 1)
            - (SELECT count(*) FROM tmp_old_c360 WHERE ma_dan_toc = '01' OR dm_dan_toc_id_goc = 1),
            
        so_dan_toc_thieu_so = so_dan_toc_thieu_so 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE ma_dan_toc IS NOT NULL AND ma_dan_toc <> '01' AND COALESCE(dm_dan_toc_id_goc, 0) <> 1)
            - (SELECT count(*) FROM tmp_old_c360 WHERE ma_dan_toc IS NOT NULL AND ma_dan_toc <> '01' AND COALESCE(dm_dan_toc_id_goc, 0) <> 1),
            
        so_dan_toc_chua_xac_dinh = so_dan_toc_chua_xac_dinh 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE ma_dan_toc IS NULL AND COALESCE(dm_dan_toc_id_goc, 0) <> 1)
            - (SELECT count(*) FROM tmp_old_c360 WHERE ma_dan_toc IS NULL AND COALESCE(dm_dan_toc_id_goc, 0) <> 1),
            
        so_nam = so_nam 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE gioi_tinh = '1')
            - (SELECT count(*) FROM tmp_old_c360 WHERE gioi_tinh = '1'),
            
        so_nu = so_nu 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE gioi_tinh = '2')
            - (SELECT count(*) FROM tmp_old_c360 WHERE gioi_tinh = '2'),

        so_gioi_tinh_khac = so_gioi_tinh_khac
            + (SELECT count(*) FROM tmp_latest_ranked WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL)
            - (SELECT count(*) FROM tmp_old_c360 WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL),
            
        so_sach_hoan_toan = so_sach_hoan_toan 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE dq_flags IS NULL OR dq_flags = '')
            - (SELECT count(*) FROM tmp_old_c360 WHERE dq_flags IS NULL OR dq_flags = ''),
            
        so_co_loi = so_co_loi 
            + (SELECT count(*) FROM tmp_latest_ranked WHERE dq_flags IS NOT NULL AND dq_flags <> '')
            - (SELECT count(*) FROM tmp_old_c360 WHERE dq_flags IS NOT NULL AND dq_flags <> ''),
            
        updated_at = clock_timestamp()
    WHERE id = 1;

    -- 2. Cập nhật Delta vào c360.bi_nhom_tuoi_gioi_tinh
    WITH categorized_new AS (
        SELECT 
            CASE 
                WHEN ngay_sinh IS NULL OR LENGTH(TRIM(ngay_sinh)) < 4 OR SUBSTRING(TRIM(ngay_sinh), 1, 4) !~ '^[0-9]{4}$' THEN '0. Không xác định'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) < 15 THEN '1. Trẻ em (<15)'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 15 AND 18 THEN '2. Thanh niên (15-18)'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 19 AND 60 THEN '3. Tuổi lao động (19-60)'
                ELSE '4. Ngoài tuổi lao động (>60)'
            END AS nhom_tuoi,
            gioi_tinh,
            1 AS delta
        FROM tmp_latest_ranked
    ),
    categorized_old AS (
        SELECT 
            CASE 
                WHEN ngay_sinh IS NULL OR LENGTH(TRIM(ngay_sinh)) < 4 OR SUBSTRING(TRIM(ngay_sinh), 1, 4) !~ '^[0-9]{4}$' THEN '0. Không xác định'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) < 15 THEN '1. Trẻ em (<15)'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 15 AND 18 THEN '2. Thanh niên (15-18)'
                WHEN (2026 - SUBSTRING(TRIM(ngay_sinh), 1, 4)::INT) BETWEEN 19 AND 60 THEN '3. Tuổi lao động (19-60)'
                ELSE '4. Ngoài tuổi lao động (>60)'
            END AS nhom_tuoi,
            gioi_tinh,
            -1 AS delta
        FROM tmp_old_c360
    ),
    all_cat AS (
        SELECT * FROM categorized_new
        UNION ALL
        SELECT * FROM categorized_old
    ),
    agg_cat AS (
        SELECT 
            nhom_tuoi,
            SUM(delta) FILTER (WHERE gioi_tinh = '1') AS delta_nam,
            SUM(delta) FILTER (WHERE gioi_tinh = '2') AS delta_nu,
            SUM(delta) FILTER (WHERE gioi_tinh NOT IN ('1', '2') OR gioi_tinh IS NULL) AS delta_khac,
            SUM(delta) AS delta_tong
        FROM all_cat
        GROUP BY nhom_tuoi
    )
    UPDATE c360.bi_nhom_tuoi_gioi_tinh t
    SET 
        so_nam = t.so_nam + COALESCE(a.delta_nam, 0),
        so_nu = t.so_nu + COALESCE(a.delta_nu, 0),
        so_khac = t.so_khac + COALESCE(a.delta_khac, 0),
        tong_so = t.tong_so + COALESCE(a.delta_tong, 0)
    FROM agg_cat a
    WHERE t.nhom_tuoi = a.nhom_tuoi;

    -- 3. Cập nhật Delta vào c360.bi_dan_toc_thieu_so
    WITH ethnic_changes AS (
        SELECT ma_dan_toc, ten_dan_toc, 1 AS delta
        FROM tmp_latest_ranked
        WHERE ma_dan_toc IS NOT NULL AND ma_dan_toc <> '01' AND COALESCE(dm_dan_toc_id_goc, 0) <> 1
        UNION ALL
        SELECT ma_dan_toc, ten_dan_toc, -1 AS delta
        FROM tmp_old_c360
        WHERE ma_dan_toc IS NOT NULL AND ma_dan_toc <> '01' AND COALESCE(dm_dan_toc_id_goc, 0) <> 1
    ),
    ethnic_agg AS (
        SELECT ma_dan_toc, COALESCE(MAX(ten_dan_toc), 'Dân tộc thiểu số khác') AS ten_dan_toc, SUM(delta) AS delta_so_nguoi
        FROM ethnic_changes
        GROUP BY ma_dan_toc
    )
    INSERT INTO c360.bi_dan_toc_thieu_so (ma_dan_toc, ten_dan_toc, so_nguoi)
    SELECT ma_dan_toc, ten_dan_toc, delta_so_nguoi
    FROM ethnic_agg
    ON CONFLICT (ma_dan_toc) DO UPDATE SET
        so_nguoi = c360.bi_dan_toc_thieu_so.so_nguoi + EXCLUDED.so_nguoi;

    -- 4. Cập nhật Delta vào c360.bi_dia_ban_tinh (Đủ cả 5 chỉ tiêu)
    WITH changes_tinh AS (
        SELECT
            ma_tinh,
            ten_tinh,
            1 AS delta_tt,
            CASE WHEN ma_tinh_goc IS NOT NULL THEN 1 ELSE 0 END AS delta_tinh_goc,
            CASE WHEN so_dinh_danh IS NOT NULL THEN 1 ELSE 0 END AS delta_cccd,
            CASE WHEN so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL THEN 1 ELSE 0 END AS delta_cmnd9,
            CASE WHEN so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL THEN 1 ELSE 0 END AS delta_chua_dd
        FROM tmp_latest_ranked
        UNION ALL
        SELECT
            ma_tinh,
            ten_tinh,
            -1 AS delta_tt,
            CASE WHEN ma_tinh_goc IS NOT NULL THEN -1 ELSE 0 END AS delta_tinh_goc,
            CASE WHEN so_dinh_danh IS NOT NULL THEN -1 ELSE 0 END AS delta_cccd,
            CASE WHEN so_dinh_danh IS NULL AND so_cmtnd_goc IS NOT NULL THEN -1 ELSE 0 END AS delta_cmnd9,
            CASE WHEN so_dinh_danh IS NULL AND so_cmtnd_goc IS NULL THEN -1 ELSE 0 END AS delta_chua_dd
        FROM tmp_old_c360
    ),
    delta_tinh AS (
        SELECT 
            COALESCE(ma_tinh, '00TTT') AS ma_tinh,
            COALESCE(MAX(ten_tinh), 'Chưa xác định') AS ten_tinh,
            SUM(delta_tt) AS delta_tt,
            SUM(delta_tinh_goc) AS delta_tinh_goc,
            SUM(delta_cccd) AS delta_cccd,
            SUM(delta_cmnd9) AS delta_cmnd9,
            SUM(delta_chua_dd) AS delta_chua_dd
        FROM changes_tinh
        GROUP BY COALESCE(ma_tinh, '00TTT')
    )
    INSERT INTO c360.bi_dia_ban_tinh (
        ma_tinh, ten_tinh, so_thuong_tru, so_tinh_goc,
        so_co_cccd_12, so_chi_cmnd_9, so_chua_co_dd
    )
    SELECT 
        ma_tinh, ten_tinh, delta_tt, delta_tinh_goc,
        delta_cccd, delta_cmnd9, delta_chua_dd
    FROM delta_tinh
    ON CONFLICT (ma_tinh) DO UPDATE SET
        so_thuong_tru = c360.bi_dia_ban_tinh.so_thuong_tru + EXCLUDED.so_thuong_tru,
        so_tinh_goc   = c360.bi_dia_ban_tinh.so_tinh_goc + EXCLUDED.so_tinh_goc,
        so_co_cccd_12 = c360.bi_dia_ban_tinh.so_co_cccd_12 + EXCLUDED.so_co_cccd_12,
        so_chi_cmnd_9 = c360.bi_dia_ban_tinh.so_chi_cmnd_9 + EXCLUDED.so_chi_cmnd_9,
        so_chua_co_dd = c360.bi_dia_ban_tinh.so_chua_co_dd + EXCLUDED.so_chua_co_dd;

    -- 4.1. Cập nhật Delta vào c360.bi_dia_ban_xa (Địa bàn Xã/Phường sau sáp nhập 2025)
    WITH changes_xa AS (
        SELECT
            COALESCE(ma_tinh, '00TTT') AS ma_tinh,
            COALESCE(ma_xa, '00000') AS ma_xa,
            ten_xa,
            1 AS delta_cd,
            CASE WHEN so_dinh_danh IS NOT NULL THEN 1 ELSE 0 END AS delta_cccd
        FROM tmp_latest_ranked
        UNION ALL
        SELECT
            COALESCE(ma_tinh, '00TTT') AS ma_tinh,
            COALESCE(ma_xa, '00000') AS ma_xa,
            ten_xa,
            -1 AS delta_cd,
            CASE WHEN so_dinh_danh IS NOT NULL THEN -1 ELSE 0 END AS delta_cccd
        FROM tmp_old_c360
    ),
    delta_xa AS (
        SELECT 
            ma_tinh,
            ma_xa,
            COALESCE(MAX(ten_xa), 'Chưa xác định') AS ten_xa,
            SUM(delta_cd) AS delta_cd,
            SUM(delta_cccd) AS delta_cccd
        FROM changes_xa
        GROUP BY ma_tinh, ma_xa
    )
    INSERT INTO c360.bi_dia_ban_xa (ma_tinh, ma_xa, ten_xa, so_cong_dan, so_co_cccd_12)
    SELECT ma_tinh, ma_xa, ten_xa, delta_cd, delta_cccd
    FROM delta_xa
    ON CONFLICT (ma_tinh, ma_xa) DO UPDATE SET
        so_cong_dan   = c360.bi_dia_ban_xa.so_cong_dan + EXCLUDED.so_cong_dan,
        so_co_cccd_12 = c360.bi_dia_ban_xa.so_co_cccd_12 + EXCLUDED.so_co_cccd_12;

    -- 5. Cập nhật Delta vào c360.bi_chat_luong_tong_quan
    WITH old_flags AS (
        SELECT 
            COUNT(*) FILTER (WHERE position('XA_KHONG_MAP' in dq_flags) > 0) AS f_xa_khong_map,
            COUNT(*) FILTER (WHERE position('XA_MO_HO' in dq_flags) > 0) AS f_xa_mo_ho,
            COUNT(*) FILTER (WHERE position('TINH_LECH_XA' in dq_flags) > 0) AS f_tinh_lech_xa,
            COUNT(*) FILTER (WHERE position('TINH_KHONG_MAP' in dq_flags) > 0) AS f_tinh_khong_map,
            COUNT(*) FILTER (WHERE position('CCCD_THIEU_12_SO' in dq_flags) > 0) AS f_cccd_thieu_12,
            COUNT(*) FILTER (WHERE position('PHONE_LOI' in dq_flags) > 0) AS f_phone,
            COUNT(*) FILTER (WHERE position('QUOC_TICH_LOI' in dq_flags) > 0) AS f_quoc_tich,
            COUNT(*) FILTER (WHERE position('NGAY_SINH_LOI' in dq_flags) > 0) AS f_ngay_sinh,
            COUNT(*) FILTER (WHERE position('DAN_TOC_LOI' in dq_flags) > 0) AS f_dan_toc
        FROM tmp_old_c360
    ),
    new_flags AS (
        SELECT 
            COUNT(*) FILTER (WHERE position('XA_KHONG_MAP' in dq_flags) > 0) AS f_xa_khong_map,
            COUNT(*) FILTER (WHERE position('XA_MO_HO' in dq_flags) > 0) AS f_xa_mo_ho,
            COUNT(*) FILTER (WHERE position('TINH_LECH_XA' in dq_flags) > 0) AS f_tinh_lech_xa,
            COUNT(*) FILTER (WHERE position('TINH_KHONG_MAP' in dq_flags) > 0) AS f_tinh_khong_map,
            COUNT(*) FILTER (WHERE position('CCCD_THIEU_12_SO' in dq_flags) > 0) AS f_cccd_thieu_12,
            COUNT(*) FILTER (WHERE position('PHONE_LOI' in dq_flags) > 0) AS f_phone,
            COUNT(*) FILTER (WHERE position('QUOC_TICH_LOI' in dq_flags) > 0) AS f_quoc_tich,
            COUNT(*) FILTER (WHERE position('NGAY_SINH_LOI' in dq_flags) > 0) AS f_ngay_sinh,
            COUNT(*) FILTER (WHERE position('DAN_TOC_LOI' in dq_flags) > 0) AS f_dan_toc
        FROM tmp_latest_ranked
    )
    UPDATE c360.bi_chat_luong_tong_quan
    SET so_ban_ghi = so_ban_ghi + CASE 
        WHEN ma_loi = 'XA_KHONG_MAP' THEN (nf.f_xa_khong_map - of.f_xa_khong_map)
        WHEN ma_loi = 'XA_MO_HO' THEN (nf.f_xa_mo_ho - of.f_xa_mo_ho)
        WHEN ma_loi = 'TINH_LECH_XA' THEN (nf.f_tinh_lech_xa - of.f_tinh_lech_xa)
        WHEN ma_loi = 'TINH_KHONG_MAP' THEN (nf.f_tinh_khong_map - of.f_tinh_khong_map)
        WHEN ma_loi = 'CCCD_THIEU_12_SO' THEN (nf.f_cccd_thieu_12 - of.f_cccd_thieu_12)
        WHEN ma_loi = 'PHONE_LOI' THEN (nf.f_phone - of.f_phone)
        WHEN ma_loi = 'QUOC_TICH_LOI' THEN (nf.f_quoc_tich - of.f_quoc_tich)
        WHEN ma_loi = 'NGAY_SINH_LOI' THEN (nf.f_ngay_sinh - of.f_ngay_sinh)
        WHEN ma_loi = 'DAN_TOC_LOI' THEN (nf.f_dan_toc - of.f_dan_toc)
        ELSE 0
    END
    FROM new_flags nf, old_flags of;

    -- 6. Cập nhật Delta vào c360.bi_chat_luong_theo_tinh (Upsert an toàn cho cả tỉnh mới)
    WITH old_tinh_flags AS (
        SELECT 
            COALESCE(ma_tinh, '00TTT') AS ma_tinh,
            ten_tinh,
            -1 AS delta_total,
            CASE WHEN dq_flags IS NULL OR dq_flags = '' THEN -1 ELSE 0 END AS delta_sach,
            CASE WHEN dq_flags IS NOT NULL AND dq_flags <> '' THEN -1 ELSE 0 END AS delta_loi,
            CASE WHEN position('TINH_LECH_XA' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_tinh_lech_xa,
            CASE WHEN position('XA_MO_HO' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_xa_mo_ho,
            CASE WHEN position('NGAY_SINH_LOI' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_ngay_sinh,
            CASE WHEN position('PHONE_LOI' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_phone,
            CASE WHEN position('CCCD_THIEU_12_SO' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_cccd_thieu_12,
            CASE WHEN position('XA_KHONG_MAP' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_xa_khong_map,
            CASE WHEN position('TINH_KHONG_MAP' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_tinh_khong_map,
            CASE WHEN position('QUOC_TICH_LOI' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_quoc_tich,
            CASE WHEN position('DAN_TOC_LOI' in dq_flags) > 0 THEN -1 ELSE 0 END AS f_dan_toc
        FROM tmp_old_c360
    ),
    new_tinh_flags AS (
        SELECT 
            COALESCE(ma_tinh, '00TTT') AS ma_tinh,
            ten_tinh,
            1 AS delta_total,
            CASE WHEN dq_flags IS NULL OR dq_flags = '' THEN 1 ELSE 0 END AS delta_sach,
            CASE WHEN dq_flags IS NOT NULL AND dq_flags <> '' THEN 1 ELSE 0 END AS delta_loi,
            CASE WHEN position('TINH_LECH_XA' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_tinh_lech_xa,
            CASE WHEN position('XA_MO_HO' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_xa_mo_ho,
            CASE WHEN position('NGAY_SINH_LOI' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_ngay_sinh,
            CASE WHEN position('PHONE_LOI' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_phone,
            CASE WHEN position('CCCD_THIEU_12_SO' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_cccd_thieu_12,
            CASE WHEN position('XA_KHONG_MAP' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_xa_khong_map,
            CASE WHEN position('TINH_KHONG_MAP' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_tinh_khong_map,
            CASE WHEN position('QUOC_TICH_LOI' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_quoc_tich,
            CASE WHEN position('DAN_TOC_LOI' in dq_flags) > 0 THEN 1 ELSE 0 END AS f_dan_toc
        FROM tmp_latest_ranked
    ),
    all_tinh_flags AS (
        SELECT * FROM new_tinh_flags
        UNION ALL
        SELECT * FROM old_tinh_flags
    ),
    agg_tinh_flags AS (
        SELECT 
            ma_tinh,
            COALESCE(MAX(ten_tinh), 'Chưa xác định') AS ten_tinh,
            SUM(delta_total) AS d_total,
            SUM(delta_sach) AS d_sach,
            SUM(delta_loi) AS d_loi,
            SUM(f_tinh_lech_xa) AS d_tinh_lech_xa,
            SUM(f_xa_mo_ho) AS d_xa_mo_ho,
            SUM(f_ngay_sinh) AS d_ngay_sinh,
            SUM(f_phone) AS d_phone,
            SUM(f_cccd_thieu_12) AS d_cccd_thieu_12,
            SUM(f_xa_khong_map) AS d_xa_khong_map,
            SUM(f_tinh_khong_map) AS d_tinh_khong_map,
            SUM(f_quoc_tich) AS d_quoc_tich,
            SUM(f_dan_toc) AS d_dan_toc
        FROM all_tinh_flags
        GROUP BY ma_tinh
    )
    INSERT INTO c360.bi_chat_luong_theo_tinh (
        ma_tinh, ten_tinh, tong_so_cong_dan, so_sach_hoan_toan, so_co_loi,
        loi_tinh_lech_xa, loi_xa_mo_ho, loi_ngay_sinh, loi_phone,
        loi_cccd_thieu_12, loi_xa_khong_map, loi_tinh_khong_map,
        loi_quoc_tich, loi_dan_toc
    )
    SELECT 
        ma_tinh, ten_tinh,
        COALESCE(d_total, 0), COALESCE(d_sach, 0), COALESCE(d_loi, 0),
        COALESCE(d_tinh_lech_xa, 0), COALESCE(d_xa_mo_ho, 0), COALESCE(d_ngay_sinh, 0), COALESCE(d_phone, 0),
        COALESCE(d_cccd_thieu_12, 0), COALESCE(d_xa_khong_map, 0), COALESCE(d_tinh_khong_map, 0),
        COALESCE(d_quoc_tich, 0), COALESCE(d_dan_toc, 0)
    FROM agg_tinh_flags
    ON CONFLICT (ma_tinh) DO UPDATE SET
        tong_so_cong_dan  = c360.bi_chat_luong_theo_tinh.tong_so_cong_dan + EXCLUDED.tong_so_cong_dan,
        so_sach_hoan_toan = c360.bi_chat_luong_theo_tinh.so_sach_hoan_toan + EXCLUDED.so_sach_hoan_toan,
        so_co_loi         = c360.bi_chat_luong_theo_tinh.so_co_loi + EXCLUDED.so_co_loi,
        loi_tinh_lech_xa  = c360.bi_chat_luong_theo_tinh.loi_tinh_lech_xa + EXCLUDED.loi_tinh_lech_xa,
        loi_xa_mo_ho      = c360.bi_chat_luong_theo_tinh.loi_xa_mo_ho + EXCLUDED.loi_xa_mo_ho,
        loi_ngay_sinh     = c360.bi_chat_luong_theo_tinh.loi_ngay_sinh + EXCLUDED.loi_ngay_sinh,
        loi_phone         = c360.bi_chat_luong_theo_tinh.loi_phone + EXCLUDED.loi_phone,
        loi_cccd_thieu_12 = c360.bi_chat_luong_theo_tinh.loi_cccd_thieu_12 + EXCLUDED.loi_cccd_thieu_12,
        loi_xa_khong_map  = c360.bi_chat_luong_theo_tinh.loi_xa_khong_map + EXCLUDED.loi_xa_khong_map,
        loi_tinh_khong_map= c360.bi_chat_luong_theo_tinh.loi_tinh_khong_map + EXCLUDED.loi_tinh_khong_map,
        loi_quoc_tich     = c360.bi_chat_luong_theo_tinh.loi_quoc_tich + EXCLUDED.loi_quoc_tich,
        loi_dan_toc       = c360.bi_chat_luong_theo_tinh.loi_dan_toc + EXCLUDED.loi_dan_toc;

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
