#!/usr/bin/env python3
"""
streaming_pipeline/scripts/test_c360_api.py
-----------------------------------------------------------------------------
BỘ KIỂM THỬ TỰ ĐỘNG TOÀN DIỆN C360 REST API:
- Auth X-API-Key & Scope (401/403)
- API 1: Tra cứu đơn lẻ 3 tầng + 409 Conflict + 400 Invalid
- API 2: Tra cứu lô (1-1 INVALID, trùng lặp, >30 ký tự, rỗng, đếm rõ request/lỗi/found)
- API 3: Tìm kiếm bắt buộc full ho_ten + khoảng ngay_sinh + count(*) + phân trang
- API 4: CDC Stream với tu_thoi_diem, chặn nửa cursor (400), margin 120s, thao_tac U/D
- Async Batch Audit Log (c360.api_audit_log)
-----------------------------------------------------------------------------
"""

import argparse
import os
import time
import psycopg2
import requests


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Thiếu biến môi trường bắt buộc: {name}")
    return value


MASTER_KEY = required_env("C360_MASTER_API_KEY")
READONLY_KEY = required_env("C360_READONLY_API_KEY")


def get_db(host: str):
    conn = psycopg2.connect(
        host=host,
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "vss_admin"),
        password=required_env("DB_PASS"),
        dbname=os.getenv("DB_NAME", "datahub"),
    )
    conn.set_session(readonly=True, autocommit=False)
    return conn


def pick_test_samples(db_host: str):
    """Lấy nhanh các mẫu test thực tế dựa trên Index (không scan toàn bảng 28M dòng)."""
    conn = get_db(db_host)
    cur = conn.cursor()

    # Lấy 1 mẫu ổn định (dùng PK scan nên tức thì & không bị biến động bởi heap free-space)
    cur.execute(
        """
        SELECT ma_cd, ma_cd_old, so_dinh_danh, ho_ten, ngay_sinh
        FROM c360.thong_tin_ca_nhan
        WHERE ma_cd >= '0000100000'
          AND so_dinh_danh IS NOT NULL
          AND ho_ten IS NOT NULL
        ORDER BY ma_cd ASC
        LIMIT 200;
        """
    )
    rows = cur.fetchall()
    unique_sample = None
    for row in rows:
        cur.execute(
            "SELECT COUNT(*) FROM c360.thong_tin_ca_nhan WHERE so_dinh_danh = %s;",
            (row[2],),
        )
        if cur.fetchone()[0] == 1:
            unique_sample = row
            break

    # Lấy 1 mẫu có ma_cd_old duy nhất
    cur.execute(
        """
        SELECT ma_cd, ma_cd_old
        FROM c360.thong_tin_ca_nhan
        WHERE ma_cd >= '0000000001'
          AND ma_cd_old IS NOT NULL
        ORDER BY ma_cd ASC
        LIMIT 50;
        """
    )
    old_sample = None
    for ma_cd, ma_cd_old in cur.fetchall():
        cur.execute(
            "SELECT COUNT(*) FROM c360.thong_tin_ca_nhan WHERE ma_cd_old = %s;",
            (ma_cd_old,),
        )
        if cur.fetchone()[0] == 1:
            old_sample = (ma_cd, ma_cd_old)
            break

    # Lấy 1 CCCD xung đột (> 1 người dùng chung) cực nhanh bằng Index probe
    cur.execute(
        """
        SELECT c1.so_dinh_danh
        FROM (
            SELECT ma_cd, so_dinh_danh
            FROM c360.thong_tin_ca_nhan
            WHERE ma_cd >= '0000697000'
              AND so_dinh_danh IS NOT NULL
            ORDER BY ma_cd ASC
            LIMIT 1000
        ) c1
        WHERE EXISTS (
            SELECT 1
            FROM c360.thong_tin_ca_nhan c2
            WHERE c2.so_dinh_danh = c1.so_dinh_danh
              AND c2.ma_cd <> c1.ma_cd
        )
        LIMIT 1;
        """
    )
    conflict_row = cur.fetchone()
    conflict_cccd = conflict_row[0] if conflict_row else None
    conflict_cccd_cnt = 0
    if conflict_cccd:
        cur.execute(
            "SELECT COUNT(*) FROM c360.thong_tin_ca_nhan WHERE so_dinh_danh = %s;",
            (conflict_cccd,),
        )
        conflict_cccd_cnt = cur.fetchone()[0]

    # Lấy mốc thời gian mẫu và mẫu tombstone 'D' đủ ngưỡng 120s (nếu có)
    cur.execute(
        """
        SELECT min(sync_date), max(sync_date),
               min(sync_date) FILTER (WHERE thao_tac = 'D'),
               COUNT(*) FILTER (WHERE thao_tac = 'U'),
               COUNT(*) FILTER (WHERE thao_tac = 'D')
        FROM c360.c360_change_log
        WHERE sync_date <= (clock_timestamp() - interval '120 seconds');
        """
    )
    cl_min, cl_max, cl_min_d, cl_u, cl_d = cur.fetchone()

    cur.close()
    conn.close()
    assert unique_sample is not None, "Không tìm thấy mẫu CCCD duy nhất để test!"
    return {
        "ma_cd": unique_sample[0],
        "so_dinh_danh": unique_sample[2],
        "ho_ten": unique_sample[3].strip(),
        "ngay_sinh": unique_sample[4],
        "old_sample": old_sample,
        "conflict_cccd": conflict_cccd,
        "conflict_cccd_cnt": conflict_cccd_cnt,
        "cl_min": cl_min,
        "cl_max": cl_max,
        "cl_min_d": cl_min_d,
        "cl_u": cl_u,
        "cl_d": cl_d,
    }


def main():
    parser = argparse.ArgumentParser(description="E2E test suite cho C360 REST API")
    parser.add_argument(
        "--base-url",
        default=os.getenv("C360_API_BASE_URL", "http://localhost:8000"),
        help="URL gốc của REST API",
    )
    parser.add_argument(
        "--db-host",
        default=os.getenv("DB_HOST", "localhost"),
        help="Host PostgreSQL để lấy mẫu đối chiếu",
    )
    args = parser.parse_args()

    base_url = args.base_url.rstrip("/")

    print("=" * 80)
    print(f"   KIỂM THỬ TOÀN DIỆN REST API C360 ({base_url})")
    print("=" * 80)

    # [TEST 1] Health Check
    print("\n[TEST 1] Health Check (/health)...")
    t0 = time.time()
    res = requests.get(f"{base_url}/health", timeout=5)
    assert res.status_code == 200, f"Health check thất bại: {res.text}"
    print(f"    PASS ({(time.time()-t0)*1000:.2f}ms): {res.json()}")

    conn = get_db(args.db_host)
    cur = conn.cursor()
    cur.execute("SELECT COALESCE(MAX(id), 0) FROM c360.api_audit_log;")
    audit_floor_id = cur.fetchone()[0]
    cur.close()
    conn.close()

    # [TEST 2] Bảo mật X-API-Key & Scopes
    print("\n[TEST 2] Bảo mật X-API-Key & Scope...")
    res = requests.get(f"{base_url}/api/v1/ca-nhan/0000000001", timeout=5)
    assert res.status_code == 401, f"Mong đợi 401 khi thiếu key, nhận {res.status_code}"

    res = requests.get(
        f"{base_url}/api/v1/ca-nhan/0000000001",
        headers={"X-API-Key": "sai_key_roi"},
        timeout=5,
    )
    assert res.status_code == 401, f"Mong đợi 401 khi sai key, nhận {res.status_code}"

    res = requests.get(
        f"{base_url}/api/v1/ca-nhan/thay-doi",
        headers={"X-API-Key": READONLY_KEY},
        timeout=5,
    )
    assert res.status_code == 403, f"Mong đợi 403 khi READONLY gọi /thay-doi, nhận {res.status_code}"

    res = requests.post(
        f"{base_url}/api/v1/ca-nhan/tra-cuu-lo",
        json={"ma_danh_sach": ["0000000001"]},
        headers={"X-API-Key": READONLY_KEY},
        timeout=5,
    )
    assert res.status_code == 403, f"Mong đợi 403 khi READONLY gọi /tra-cuu-lo, nhận {res.status_code}"
    print("    PASS: 401 (thiếu/sai key) và 403 (sai scope) hoạt động chính xác.")

    print("\n[*] Đang chuẩn bị mẫu kiểm thử từ PostgreSQL...")
    samples = pick_test_samples(args.db_host)
    headers = {"X-API-Key": MASTER_KEY}
    print("    Đã chọn đủ fixture DB; toàn bộ giá trị định danh được che.")

    # [TEST 3] API 1: Tra cứu đơn lẻ 3 tầng
    print("\n[TEST 3] API 1: GET /api/v1/ca-nhan/{ma}...")
    t0 = time.time()
    r1 = requests.get(f"{base_url}/api/v1/ca-nhan/{samples['ma_cd']}", headers=headers, timeout=5)
    assert r1.status_code == 200 and r1.json()["ma_cd"] == samples["ma_cd"]
    print(f"    3.1 Tầng 1 (ma_cd) -> 200 OK ({(time.time()-t0)*1000:.2f}ms)")

    if samples["old_sample"]:
        old_macd, old_val = samples["old_sample"]
        t0 = time.time()
        r2 = requests.get(f"{base_url}/api/v1/ca-nhan/{old_val}", headers=headers, timeout=5)
        assert r2.status_code == 200 and r2.json()["ma_cd"] == old_macd
        print(f"    3.2 Tầng 2 (ma_cd_old đã che) -> 200 OK ({(time.time()-t0)*1000:.2f}ms)")

    t0 = time.time()
    r3 = requests.get(f"{base_url}/api/v1/ca-nhan/{samples['so_dinh_danh']}", headers=headers, timeout=5)
    assert r3.status_code == 200 and r3.json()["ma_cd"] == samples["ma_cd"]
    print(f"    3.3 Tầng 3 (số định danh đã che) -> 200 OK ({(time.time()-t0)*1000:.2f}ms)")

    r404 = requests.get(f"{base_url}/api/v1/ca-nhan/MA_KHONG_TON_TAI_999", headers=headers, timeout=5)
    assert r404.status_code == 404
    r400 = requests.get(f"{base_url}/api/v1/ca-nhan/{'X'*35}", headers=headers, timeout=5)
    assert r400.status_code == 400
    print("    3.4 404 (không tồn tại) & 400 (>30 ký tự) -> PASS")

    if samples["conflict_cccd"]:
        t0 = time.time()
        r409 = requests.get(f"{base_url}/api/v1/ca-nhan/{samples['conflict_cccd']}", headers=headers, timeout=5)
        assert r409.status_code == 409
        body409 = r409.json()
        assert len(body409["candidates"]) == samples["conflict_cccd_cnt"]
        print(f"    3.5 Xung đột định danh ({samples['conflict_cccd_cnt']} người) -> 409 Conflict ({(time.time()-t0)*1000:.2f}ms)")

    # [TEST 4] API 2: Tra cứu theo lô (Option A: 1-1 + INVALID lý do)
    print("\n[TEST 4] API 2: POST /api/v1/ca-nhan/tra-cuu-lo...")
    batch_input = [
        samples["ma_cd"],                # 0: FOUND (MA_CD)
        samples["ma_cd"],                # 1: INVALID (trùng lần 2)
        "",                              # 2: INVALID (rỗng)
        "   ",                           # 3: INVALID (chỉ khoảng trắng)
        "QUA_30_KY_TU_" + "X" * 25,      # 4: INVALID (> 30 ký tự)
        "ABC DEF!",                      # 5: INVALID (ký tự/khoảng trắng sai)
        samples["so_dinh_danh"],         # 6: FOUND (SO_DINH_DANH)
        "MA_KHONG_CO_999",               # 7: NOT_FOUND
    ]
    if samples["old_sample"]:
        batch_input.append(samples["old_sample"][1])  # 8: FOUND (MA_CD_OLD)
    if samples["conflict_cccd"]:
        batch_input.append(samples["conflict_cccd"])  # 9: CONFLICT

    t0 = time.time()
    rb = requests.post(
        f"{base_url}/api/v1/ca-nhan/tra-cuu-lo",
        json={"ma_danh_sach": batch_input},
        headers=headers,
        timeout=10,
    )
    assert rb.status_code == 200, f"Batch lỗi: {rb.text}"
    bjson = rb.json()
    assert bjson["tong_so_yeu_cau"] == len(batch_input)
    assert bjson["so_khong_dat"] == 5, f"Kỳ vọng 5 bản ghi không đạt, nhận {bjson['so_khong_dat']}"
    assert len(bjson["results"]) == len(batch_input), "results[] phải giữ đủ 1-1 với request"
    assert bjson["results"][1]["status"] == "INVALID" and "trùng" in bjson["results"][1]["ly_do"].lower()
    assert bjson["results"][2]["status"] == "INVALID"
    assert bjson["results"][4]["status"] == "INVALID"
    assert bjson["results"][5]["status"] == "INVALID"
    print(
        f"    4.1 Batch ({(time.time()-t0)*1000:.2f}ms): YeuCau={bjson['tong_so_yeu_cau']} | "
        f"KhongDat={bjson['so_khong_dat']} | HopLe={bjson['so_hop_le']} | "
        f"Found={bjson['so_tim_thay']} | Conflict={bjson['so_xung_dot']} | NotFound={bjson['so_khong_thay']}"
    )

    rb_over = requests.post(
        f"{base_url}/api/v1/ca-nhan/tra-cuu-lo",
        json={"ma_danh_sach": ["0000000001"] * 1001},
        headers=headers,
        timeout=5,
    )
    assert rb_over.status_code == 422, f"Quá 1000 mã phải trả 422, nhận {rb_over.status_code}"
    rb_number = requests.post(
        f"{base_url}/api/v1/ca-nhan/tra-cuu-lo",
        json={"ma_danh_sach": [123456]},
        headers=headers,
        timeout=5,
    )
    assert rb_number.status_code == 422, "Phần tử batch kiểu số phải bị từ chối thay vì ép chuỗi"
    print("    4.2 Chặn lô > 1,000 mã và phần tử không phải chuỗi -> 422 PASS")

    # [TEST 5] API 3: Tìm kiếm bắt buộc full ho_ten + khoảng ngay_sinh
    print("\n[TEST 5] API 3: GET /api/v1/ca-nhan/tim-kiem...")
    rs_missing = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ngay_sinh": "1990"},
        headers=headers,
        timeout=5,
    )
    assert rs_missing.status_code == 422, f"Thiếu ho_ten phải trả 422, nhận {rs_missing.status_code}"

    rs_blank = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ho_ten": "   "},
        headers=headers,
        timeout=5,
    )
    assert rs_blank.status_code == 400, f"ho_ten rỗng phải trả 400, nhận {rs_blank.status_code}"

    rs_bad_dob = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ho_ten": samples["ho_ten"], "ngay_sinh": "199"},
        headers=headers,
        timeout=5,
    )
    assert rs_bad_dob.status_code == 400, f"ngay_sinh sai định dạng phải trả 400, nhận {rs_bad_dob.status_code}"

    for bad_dob in ("199013", "20230229"):
        response = requests.get(
            f"{base_url}/api/v1/ca-nhan/tim-kiem",
            params={"ho_ten": samples["ho_ten"], "ngay_sinh": bad_dob},
            headers=headers,
            timeout=5,
        )
        assert response.status_code == 400, f"ngay_sinh sai lịch phải trả 400: {bad_dob}"

    rs_bad_province = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ho_ten": samples["ho_ten"], "ma_tinh": "ABC"},
        headers=headers,
        timeout=5,
    )
    assert rs_bad_province.status_code == 400, "ma_tinh không đủ 3 chữ số phải trả 400"

    rs_deep_page = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ho_ten": samples["ho_ten"], "page": 100000, "page_size": 10},
        headers=headers,
        timeout=5,
    )
    assert rs_deep_page.status_code == 400, "OFFSET sâu phải bị chặn và hướng dẫn dùng cursor"

    t0 = time.time()
    rs_ok = requests.get(
        f"{base_url}/api/v1/ca-nhan/tim-kiem",
        params={"ho_ten": f"  {samples['ho_ten'].lower()}  ", "page": 1, "page_size": 10},
        headers=headers,
        timeout=10,
    )
    assert rs_ok.status_code == 200, rs_ok.text
    sjson = rs_ok.json()
    assert sjson["total"] >= 1
    print(f"    5.1 Tìm theo full họ tên đã che -> total={sjson['total']}, pages={sjson['total_pages']} ({(time.time()-t0)*1000:.2f}ms)")

    if sjson["has_more"]:
        first_page_ids = {item["ma_cd"] for item in sjson["items"]}
        rs_cursor = requests.get(
            f"{base_url}/api/v1/ca-nhan/tim-kiem",
            params={
                "ho_ten": samples["ho_ten"],
                "cursor_ma_cd": sjson["next_cursor_ma_cd"],
                "page_size": 10,
            },
            headers=headers,
            timeout=10,
        )
        assert rs_cursor.status_code == 200, rs_cursor.text
        cursor_json = rs_cursor.json()
        assert cursor_json["pagination_mode"] == "cursor"
        assert first_page_ids.isdisjoint({item["ma_cd"] for item in cursor_json["items"]})
        print("    5.2 Keyset cursor trả trang kế tiếp không trùng lặp -> PASS")

    if samples["ngay_sinh"] and len(samples["ngay_sinh"]) >= 4:
        yr = samples["ngay_sinh"][:4]
        t0 = time.time()
        rs_dob = requests.get(
            f"{base_url}/api/v1/ca-nhan/tim-kiem",
            params={"ho_ten": samples["ho_ten"], "ngay_sinh": yr, "page": 1, "page_size": 10},
            headers=headers,
            timeout=10,
        )
        assert rs_dob.status_code == 200
        assert rs_dob.json()["total"] >= 1
        print(f"    5.2 Tìm kết hợp năm sinh đã che (range scan) -> total={rs_dob.json()['total']} ({(time.time()-t0)*1000:.2f}ms)")

    # [TEST 6] API 4: CDC Stream Cursor + tu_thoi_diem + Half-cursor 400 + thao_tac U/D
    print("\n[TEST 6] API 4: GET /api/v1/ca-nhan/thay-doi...")
    r_half1 = requests.get(
        f"{base_url}/api/v1/ca-nhan/thay-doi",
        params={"cursor_sync_date": "2026-11-12T00:00:00"},
        headers=headers,
        timeout=5,
    )
    assert r_half1.status_code == 400, f"Nửa cursor phải trả 400, nhận {r_half1.status_code}"
    r_half2 = requests.get(
        f"{base_url}/api/v1/ca-nhan/thay-doi",
        params={"cursor_ma_cd": "0000000001"},
        headers=headers,
        timeout=5,
    )
    assert r_half2.status_code == 400, f"Chỉ có cursor_ma_cd phải trả 400, nhận {r_half2.status_code}"
    print("    6.1 Chặn nửa cursor -> 400 PASS")

    # Kéo với tu_thoi_diem (tùy chọn)
    since_iso = samples["cl_min"].isoformat() if samples["cl_min"] else "2026-11-11T00:00:00"
    t0 = time.time()
    rc1 = requests.get(
        f"{base_url}/api/v1/ca-nhan/thay-doi",
        params={"tu_thoi_diem": since_iso, "limit": 20},
        headers=headers,
        timeout=10,
    )
    assert rc1.status_code == 200, rc1.text
    cjson1 = rc1.json()
    assert cjson1["safe_margin_seconds"] == 120
    for it in cjson1["items"]:
        assert it["thao_tac"] in ("U", "D")
        if it["thao_tac"] == "U":
            assert it["data"] is not None
    print(f"    6.2 Trang 1 (tu_thoi_diem={since_iso[:19]}) -> {cjson1['so_ban_ghi']} dòng ({(time.time()-t0)*1000:.2f}ms), thao_tac mẫu={cjson1['items'][0]['thao_tac'] if cjson1['items'] else 'N/A'}")

    if cjson1["has_more"] and cjson1["next_cursor"]:
        t0 = time.time()
        rc2 = requests.get(
            f"{base_url}/api/v1/ca-nhan/thay-doi",
            params={
                "tu_thoi_diem": since_iso,
                "cursor_sync_date": cjson1["next_cursor"]["cursor_sync_date"],
                "cursor_ma_cd": cjson1["next_cursor"]["cursor_ma_cd"],
                "limit": 20,
            },
            headers=headers,
            timeout=10,
        )
        assert rc2.status_code == 200, rc2.text
        cjson2 = rc2.json()
        p1_keys = {(x["sync_date"], x["ma_cd"]) for x in cjson1["items"]}
        p2_keys = {(x["sync_date"], x["ma_cd"]) for x in cjson2["items"]}
        assert not (p1_keys & p2_keys), "Trang 2 bị trùng bản ghi với Trang 1!"
        print(f"    6.3 Trang 2 dùng cursor -> {cjson2['so_ban_ghi']} dòng không trùng lặp ({(time.time()-t0)*1000:.2f}ms)")

    if samples["cl_min_d"]:
        d_since = samples["cl_min_d"].isoformat()
        rd = requests.get(
            f"{base_url}/api/v1/ca-nhan/thay-doi",
            params={"tu_thoi_diem": d_since, "limit": 50},
            headers=headers,
            timeout=10,
        )
        assert rd.status_code == 200, rd.text
        d_items = [x for x in rd.json()["items"] if x["thao_tac"] == "D"]
        assert len(d_items) >= 1 and d_items[0]["data"] is None, "Tombstone 'D' phải có data=None"
        print(f"    6.4 Xác minh sự kiện Xóa cứng (thao_tac='D', data=null) từ mốc {d_since[:19]} -> {len(d_items)} bản ghi PASS")
    else:
        print("    6.4 Ghi nhận Tombstone 'D' mới tạo chưa qua ngưỡng an toàn 120s (sẽ xuất hiện sau 2 phút).")

    # [TEST 7] Audit Log (đợi 2.5s cho background flusher ghi batch)
    print("\n[TEST 7] Kiểm tra Thread-safe Batch Audit Log (c360.api_audit_log)...")
    time.sleep(2.5)
    conn = get_db(args.db_host)
    cur = conn.cursor()
    cur.execute(
        """
        SELECT endpoint, http_method, status_code, so_ban_ghi_tra_ve,
               thoi_gian_xu_ly_ms, client_name, params
        FROM c360.api_audit_log
        WHERE id > %s
        ORDER BY created_at DESC
        LIMIT 50;
        """,
        (audit_floor_id,),
    )
    logs = cur.fetchall()
    cur.close()
    conn.close()
    assert len(logs) >= 5, f"Mong đợi tối thiểu 5 dòng audit mới, thấy {len(logs)}"
    assert all(row[6].get("_redacted") is True for row in logs), "Audit mới phải được khử PII"
    assert all("/api/v1/ca-nhan/0" not in row[0] for row in logs), "Endpoint audit còn chứa mã động"
    print(f"    PASS: Đã ghi nhận {len(logs)} bản ghi audit mới nhất:")
    for log_row in logs[:6]:
        print(f"       - [{log_row[1]}] {log_row[0]:<34} -> HTTP {log_row[2]} ({log_row[3]} rows, {log_row[4]}ms)")

    print("\n" + "=" * 80)
    print("   HOÀN TẤT 100% BÀI KIỂM THỬ C360 REST API!")
    print("=" * 80)


if __name__ == "__main__":
    main()
