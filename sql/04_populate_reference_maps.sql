-- =============================================================================
-- streaming_pipeline/sql/04_populate_reference_maps.sql
-- NẠP VÀ CHUẨN HÓA 3 BẢNG TRA CỨU DANH MỤC (C360 LOOKUP MAPS)
-- Thực hiện DELETE + INSERT trong 1 transaction an toàn tuyệt đối
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. NẠP BẢNG MAP DÂN TỘC: c360.c360_map_dantoc
-- -----------------------------------------------------------------------------
DELETE FROM c360.c360_map_dantoc;

INSERT INTO c360.c360_map_dantoc (dm_dan_toc_id, ma_dan_toc, ten_dan_toc)
SELECT id, ma, ten
FROM mirror.vss_dm_dantoc
ON CONFLICT (dm_dan_toc_id) DO UPDATE 
SET ma_dan_toc = EXCLUDED.ma_dan_toc,
    ten_dan_toc = EXCLUDED.ten_dan_toc;

-- -----------------------------------------------------------------------------
-- 2. NẠP BẢNG MAP QUỐC TỊCH: c360.c360_map_quoc_tich
-- -----------------------------------------------------------------------------
DELETE FROM c360.c360_map_quoc_tich;

-- 2.1. Nạp theo mã chữ (vd: 'VN', 'US', 'KR'...)
INSERT INTO c360.c360_map_quoc_tich (lookup_key, ma_quoc_tich, ten_quoc_tich)
SELECT UPPER(TRIM(ma)), UPPER(TRIM(ma)), ten
FROM mirror.vss_dm_quoc_tich
WHERE ma IS NOT NULL
ON CONFLICT (lookup_key) DO UPDATE 
SET ma_quoc_tich = EXCLUDED.ma_quoc_tich,
    ten_quoc_tich = EXCLUDED.ten_quoc_tich;

-- 2.2. Nạp theo mã số ID (vd: '233' -> 'VN', 'Việt Nam')
INSERT INTO c360.c360_map_quoc_tich (lookup_key, ma_quoc_tich, ten_quoc_tich)
SELECT id::text, UPPER(TRIM(ma)), ten
FROM mirror.vss_dm_quoc_tich
WHERE id IS NOT NULL
ON CONFLICT (lookup_key) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 3. NẠP BẢNG MAP ĐỊA BÀN HÀNH CHÍNH: c360.c360_map_dbhc
-- -----------------------------------------------------------------------------
DELETE FROM c360.c360_map_dbhc;

-- 3.1. MAP CẤP TỈNH (HIỆN HÀNH & SÁP NHẬP)
WITH prov_active AS (
    SELECT ma_dbhc, LPAD(ma_dbhc, 3, '0') AS ma_tinh_std, ten, ma_dbhc_sn
    FROM mirror.vss_dm_dbhc
    WHERE ma_cha = '0003' AND tinh_trang = '1'
),
prov_hien_hanh AS (
    SELECT 'TINH'::varchar(10) AS cap_dbhc, ma_dbhc AS ma_dbhc_goc, ma_tinh_std AS ma_dbhc_moi, ten AS ten_dbhc_moi, ma_tinh_std AS ma_tinh_moi, 'HIEN_HANH'::varchar(20) AS loai_map
    FROM prov_active
    UNION ALL
    SELECT 'TINH', ma_dbhc || 'TTT', ma_tinh_std, ten, ma_tinh_std, 'HIEN_HANH'
    FROM prov_active
    UNION ALL
    SELECT 'TINH', ma_tinh_std, ma_tinh_std, ten, ma_tinh_std, 'HIEN_HANH'
    FROM prov_active
),
prov_sn_unpivoted AS (
    SELECT pa.ma_tinh_std AS ma_moi, pa.ten AS ten_moi, TRIM(sn.old_code) AS old_code
    FROM prov_active pa
    CROSS JOIN LATERAL regexp_split_to_table(pa.ma_dbhc_sn, ';') AS sn(old_code)
    WHERE pa.ma_dbhc_sn IS NOT NULL AND TRIM(sn.old_code) <> ''
),
prov_sap_nhap AS (
    SELECT 'TINH'::varchar(10) AS cap_dbhc, old_code AS ma_dbhc_goc, ma_moi AS ma_dbhc_moi, ten_moi AS ten_dbhc_moi, ma_moi AS ma_tinh_moi, 'SAP_NHAP'::varchar(20) AS loai_map
    FROM prov_sn_unpivoted
    WHERE old_code NOT IN (SELECT ma_dbhc_goc FROM prov_hien_hanh)
    UNION ALL
    SELECT 'TINH', old_code || 'TTT', ma_moi, ten_moi, ma_moi, 'SAP_NHAP'
    FROM prov_sn_unpivoted
    WHERE (old_code || 'TTT') NOT IN (SELECT ma_dbhc_goc FROM prov_hien_hanh)
    UNION ALL
    SELECT 'TINH', LPAD(old_code, 3, '0'), ma_moi, ten_moi, ma_moi, 'SAP_NHAP'
    FROM prov_sn_unpivoted
    WHERE LPAD(old_code, 3, '0') NOT IN (SELECT ma_dbhc_goc FROM prov_hien_hanh)
)
INSERT INTO c360.c360_map_dbhc (cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map)
SELECT * FROM prov_hien_hanh
UNION ALL
SELECT * FROM prov_sap_nhap
ON CONFLICT (cap_dbhc, ma_dbhc_goc) DO NOTHING;

-- 3.2. MAP CẤP XÃ (HIỆN HÀNH, SÁP NHẬP & MƠ HỒ)
WITH commune_active AS (
    SELECT c.ma_dbhc, c.ten, c.ma_dbhc_sn,
           LPAD(COALESCE(
               CASE WHEN p.ma_cha = '0003' THEN p.ma_dbhc
                    WHEN gp.ma_cha = '0003' THEN gp.ma_dbhc
                    ELSE NULL END
           ), 3, '0') AS ma_tinh_std
    FROM mirror.vss_dm_dbhc c
    LEFT JOIN mirror.vss_dm_dbhc p ON c.ma_cha = p.ma_dbhc
    LEFT JOIN mirror.vss_dm_dbhc gp ON p.ma_cha = gp.ma_dbhc
    WHERE c.ma_cha <> '0003' AND c.tinh_trang = '1'
),
-- Ưu tiên 1: Xã hiện hành
commune_self AS (
    SELECT 'XA'::varchar(10) AS cap_dbhc,
           ma_dbhc AS ma_dbhc_goc,
           ma_dbhc AS ma_dbhc_moi,
           ten AS ten_dbhc_moi,
           ma_tinh_std AS ma_tinh_moi,
           'HIEN_HANH'::varchar(20) AS loai_map,
           1 AS priority
    FROM commune_active
),
-- Tách chuỗi ma_dbhc_sn
commune_sn_unpivoted AS (
    SELECT ca.ma_dbhc AS ma_moi,
           ca.ten AS ten_moi,
           ca.ma_tinh_std AS ma_tinh_moi,
           TRIM(sn.old_code) AS ma_goc
    FROM commune_active ca
    CROSS JOIN LATERAL regexp_split_to_table(ca.ma_dbhc_sn, ';') AS sn(old_code)
    WHERE ca.ma_dbhc_sn IS NOT NULL AND TRIM(sn.old_code) <> ''
),
-- Thống kê số lượng xã mới
commune_sn_stats AS (
    SELECT ma_goc,
           COUNT(DISTINCT ma_moi) AS so_xa_moi,
           COUNT(DISTINCT ma_tinh_moi) AS so_tinh_moi,
           MIN(ma_moi) AS min_ma_moi,
           MIN(ten_moi) AS min_ten_moi,
           MIN(ma_tinh_moi) AS min_ma_tinh_moi
    FROM commune_sn_unpivoted
    GROUP BY ma_goc
),
-- Ưu tiên 2 & 3: Sáp nhập (1-1) và Mơ hồ (1-N)
commune_sn_mapped AS (
    SELECT 'XA'::varchar(10) AS cap_dbhc,
           s.ma_goc AS ma_dbhc_goc,
           CASE WHEN s.so_xa_moi = 1 THEN s.min_ma_moi ELSE NULL END AS ma_dbhc_moi,
           CASE WHEN s.so_xa_moi = 1 THEN s.min_ten_moi ELSE NULL END AS ten_dbhc_moi,
           CASE WHEN s.so_tinh_moi = 1 THEN s.min_ma_tinh_moi ELSE NULL END AS ma_tinh_moi,
           CASE WHEN s.so_xa_moi = 1 THEN 'SAP_NHAP'::varchar(20) ELSE 'MO_HO'::varchar(20) END AS loai_map,
           2 AS priority
    FROM commune_sn_stats s
),
combined AS (
    SELECT cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map,
           ROW_NUMBER() OVER (PARTITION BY cap_dbhc, ma_dbhc_goc ORDER BY priority ASC) AS rn
    FROM (
        SELECT cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map, priority FROM commune_self
        UNION ALL
        SELECT cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map, priority FROM commune_sn_mapped
    ) all_maps
)
INSERT INTO c360.c360_map_dbhc (cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map)
SELECT cap_dbhc, ma_dbhc_goc, ma_dbhc_moi, ten_dbhc_moi, ma_tinh_moi, loai_map
FROM combined
WHERE rn = 1
ON CONFLICT (cap_dbhc, ma_dbhc_goc) DO NOTHING;

COMMIT;
