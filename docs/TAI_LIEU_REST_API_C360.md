# Tài Liệu Kỹ Thuật & Hướng Dẫn Kiểm Thử REST API C360

- **Dịch vụ**: C360 Citizen Information REST API (`v1.1.0`)
- **Base URL**: `http://20.2.252.69:8000` (hoặc `http://localhost:8000` khi chạy trên VM)
- **Swagger UI / OpenAPI**:
  - Swagger UI: `http://20.2.252.69:8000/docs`
  - ReDoc: `http://20.2.252.69:8000/redoc`
  - OpenAPI JSON: `http://20.2.252.69:8000/openapi.json`
- **Tài liệu nguồn & Mã nguồn liên quan**:
  - Ứng dụng FastAPI: [main.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/main.py)
  - Schema Request/Response: [models.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/models.py)
  - Xác thực & Phân quyền: [auth.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/auth.py)
  - Ghi Audit Log bất đồng bộ: [audit.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/audit.py)
  - Connection Pool PostgreSQL: [db.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/db.py), [config.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/config.py)
  - Chuẩn hóa tiếng Việt: [utils.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/api/utils.py)
  - DDL Bảng vàng, Change Log, Auth & Audit: [03_c360_ddl.sql](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/sql/03_c360_ddl.sql), [11_sp_c360_apply_queue_bi_hook.sql](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/sql/11_sp_c360_apply_queue_bi_hook.sql), [12_api_auth_audit_ddl.sql](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/sql/12_api_auth_audit_ddl.sql)
  - Script test tự động: [test_c360_api.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/scripts/test_c360_api.py)

---

## 1. Kiến trúc Phục vụ Dữ liệu & Tối ưu DB

Dịch vụ API đọc trực tiếp từ **Gold Layer (`schema c360`)** trên PostgreSQL 16 (tách hoàn toàn tải tra cứu khỏi DB nguồn OLTP `vss` và bảng đệm `mirror`), vận hành bởi Uvicorn (`workers=2`, FastAPI đồng bộ trên AnyIO worker threadpool kết hợp `psycopg2.pool.ThreadedConnectionPool(min=5, max=20)`).

```text
Client / Swagger / Postman
   │  Header: X-API-Key
   ▼
FastAPI (0.0.0.0:8000, workers=2)
   ├── Auth Cache RAM (TTL 60s) ◄──► c360.api_keys (SHA-256)
   ├── Audit Queue RAM (thread-safe, flush mỗi 2s hoặc 50 dòng) ──► c360.api_audit_log
   ├── API 1, 2, 3 ──► c360.thong_tin_ca_nhan (~28.48M dòng, fillfactor=85)
   │                     ├── PK (ma_cd)
   │                     ├── ix_c360_ttcn_macd_old (partial WHERE ma_cd_old IS NOT NULL)
   │                     ├── ix_c360_ttcn_so_dinh_danh (partial WHERE so_dinh_danh IS NOT NULL)
   │                     └── ix_c360_ttcn_hoten_ngaysinh (ho_ten_unsigned, ngay_sinh)
   └── API 4 ──────────► c360.c360_change_log (ix_c360_change_log_cursor: sync_date, ma_cd)
                            └── LEFT JOIN c360.thong_tin_ca_nhan (hỗ trợ cả 'U' & xóa cứng 'D')
```

---

## 2. Xác thực (`X-API-Key`), Phân quyền (`Scopes`) & Audit Log

### 2.1. Danh sách API Key đang hoạt động trong DB (`c360.api_keys`)

Mọi API nghiệp vụ dưới `/api/v1/...` đều yêu cầu header `X-API-Key`. Hệ thống băm `SHA-256` giá trị key trước khi tra cứu bảng `c360.api_keys` (cache RAM `60s`):

| Tên Client | Giá trị `X-API-Key` để test | Scopes được cấp | Quyền gọi Endpoint |
|---|---|---|---|
| **Quản trị Hệ thống C360 (Master Admin)** | Cấp qua secret manager/runtime env | `ALL`, `READ_SINGLE`, `READ_BATCH`, `SEARCH`, `CDC_STREAM` | Tất cả 4 API |
| **Client chỉ đọc** | Cấp qua secret manager/runtime env | `READ_SINGLE`, `SEARCH` | Chỉ API 1 & API 3 (gọi API 2, 4 sẽ bị `403`) |

### 2.2. Mã lỗi xác thực dùng chung
- **`401 Unauthorized`**: Thiếu header `X-API-Key` hoặc key không tồn tại trong `c360.api_keys`.
- **`403 Forbidden`**: Key hợp lệ nhưng `is_active = FALSE` hoặc thiếu scope tương ứng của endpoint.

### 2.3. Quy ước Audit Log (`c360.api_audit_log`)
- Mọi request đã qua bước xác thực (gồm cả `200`, `400`, `403`, `404`, `409`) đều được đẩy non-blocking vào `queue.Queue(maxsize=10000)` trong RAM và ghi lô xuống PostgreSQL mỗi `2.0` giây (hoặc mỗi `50` dòng).
- Route động được chuẩn hóa thành `/api/v1/ca-nhan/{ma}`; `ho_ten`, mã tra cứu, tỉnh, ngày sinh và cursor chỉ lưu trạng thái `provided`/độ chính xác, không lưu giá trị raw. IPv4 được ẩn về subnet `/24`, IPv6 về `/64`.
- **Lưu ý riêng cho `401` và `422`:** Lỗi `401` (sai/thiếu key) phát sinh ở dependency xác thực trước khi vào endpoint, và `422` phát sinh ở lớp Pydantic validation của FastAPI, nên không đi vào luồng ghi `c360.api_audit_log` (nhưng vẫn có log HTTP trên `api.log`).

---

## 3. Schema Dữ liệu Trả ra Chuẩn (`CongDanModel`)

Các endpoint trả về hồ sơ công dân dưới dạng 25 trường đã chuẩn hóa (ẩn các cột gốc `*_goc`):

| Nhóm | Trường | Kiểu | Mô tả |
|---|---|---|---|
| **Định danh** | `ma_cd`, `ma_cd_old`, `so_dinh_danh` | `string` | Mã C360 hiện hành, mã cũ trước sáp nhập/đổi mã, số định danh 12 số |
| **Nhân thân** | `ho_ten`, `ho_ten_unsigned`, `gioi_tinh`, `ngay_sinh`, `noi_sinh`, `noi_ks` | `string` | `gioi_tinh`: `'1'` (Nam), `'2'` (Nữ); `ngay_sinh`: `'YYYYMMDD'`, `'YYYYMM'`, hoặc `'YYYY'` |
| **Liên hệ** | `phone_number`, `email_acc` | `string` | SĐT chuẩn 10 số đầu `0` (`null` nếu SĐT gốc lỗi), email |
| **Địa bàn (2025)** | `ma_tinh`, `ten_tinh`, `ma_xa`, `ten_xa`, `dia_chi_day_du` | `string` | Tỉnh/Xã sau sáp nhập 2025 (ưu tiên map từ Xã trước, Tỉnh sau) |
| **Quốc tịch & Dân tộc** | `ma_quoc_tich`, `ten_quoc_tich`, `ma_dan_toc`, `ten_dan_toc` | `string` | Đã quy chuẩn danh mục thống nhất |
| **Hộ gia đình** | `ma_ho_gd_moi_nhat`, `qh_chu_ho`, `ischu_ho` | `string` | Snapshot hộ mới nhất theo `modify_date` giảm dần |
| **Chất lượng & CDC** | `dq_flags`, `sync_date` | `string` / `datetime` | Chuỗi cờ lỗi phân cách bởi `;` (vd `'TINH_LECH_XA'`, hoặc `null` nếu sạch) và mốc đồng bộ UTC |

---

## 4. Đặc tả Chi tiết Từng Endpoint & Mẫu Test Thực tế

### 4.0. Health Check — `GET /health`
- **Xác thực**: Không cần `X-API-Key`.
- **Mục đích**: Kiểm tra API đang sống và kết nối PostgreSQL (`SELECT 1;`) còn thông suốt.
- **Response `200 OK`**:
  ```json
  {
    "status": "UP",
    "database": "CONNECTED",
    "timestamp": "2026-11-13T04:09:38.630568"
  }
  ```

---

### 4.1. API 1: Tra cứu cá nhân đơn lẻ theo mã — `GET /api/v1/ca-nhan/{ma}`

- **Scope yêu cầu**: `READ_SINGLE` (cả Master Key và Readonly Key đều dùng được).
- **Quy tắc Validate đầu vào (`{ma}`)**:
  - Tự động `.strip()` khoảng trắng hai đầu.
  - Không được rỗng, độ dài tối đa **`30` ký tự**, chỉ chấp nhận `[A-Za-z0-9_-]`. Nếu vi phạm → **`400 Bad Request`**.
- **Luồng tra cứu 3 tầng ưu tiên (`cascade`)**:
  1. **Tầng 1 (`ma_cd`)**: Tìm theo PK `thong_tin_ca_nhan_pkey`. Có → trả `200 OK`.
  2. **Tầng 2 (`ma_cd_old`)**: Nếu chưa thấy, tìm qua partial index `ix_c360_ttcn_macd_old`. Có đúng 1 → trả `200 OK`; có ≥ 2 → trả **`409 Conflict`** kèm mảng `candidates`.
  3. **Tầng 3 (`so_dinh_danh`)**: Nếu vẫn chưa thấy, tìm qua partial index `ix_c360_ttcn_so_dinh_danh`. Có đúng 1 → trả `200 OK`; có ≥ 2 → trả **`409 Conflict`**.
  4. Không khớp cả 3 tầng → **`404 Not Found`**.

#### Dữ liệu mẫu thật trên DB & Lệnh test nhanh:
| Kịch bản | Mã truyền vào `{ma}` | HTTP mong đợi |
|---|---|---|
| Tầng 1 (`ma_cd`) | Fixture mã hiện tại lấy động từ DB | `200 OK` |
| Tầng 2 (`ma_cd_old`) | Fixture mã cũ duy nhất lấy động từ DB | `200 OK`, cùng hồ sơ fixture tầng 1 |
| Tầng 3 (`so_dinh_danh` duy nhất) | Fixture số định danh duy nhất lấy động từ DB | `200 OK`, cùng hồ sơ fixture tầng 1 |
| Xung đột định danh | Fixture số định danh có nhiều hồ sơ | `409 Conflict` (`tier_xung_dot = "SO_DINH_DANH"`) |
| Không tồn tại | `KHONG_TON_TAI_999` | `404 Not Found` |
| Quá 30 ký tự / chứa ký tự lạ | `MA_QUA_DAI_123456789012345678901` hoặc `ABC%20DEF` | `400 Bad Request` |

**Ví dụ `200 OK` đã che dữ liệu (`GET /api/v1/ca-nhan/{fixture}`):**
```json
{
  "ma_cd": "<masked>",
  "ma_cd_old": "<masked>",
  "so_dinh_danh": "<masked>",
  "ho_ten": "<masked>",
  "ho_ten_unsigned": "<masked>",
  "gioi_tinh": "2",
  "ngay_sinh": "<masked>",
  "noi_sinh": "<masked>",
  "noi_ks": "<masked>",
  "phone_number": "<masked>",
  "email_acc": null,
  "ma_tinh": "001",
  "ten_tinh": "Thành phố Hà Nội",
  "ma_xa": "00004",
  "ten_xa": "Phường Trúc Bạch",
  "dia_chi_day_du": "<masked>",
  "ma_quoc_tich": "VN",
  "ten_quoc_tich": "Việt Nam",
  "ma_dan_toc": "01",
  "ten_dan_toc": "Kinh",
  "ma_ho_gd_moi_nhat": "<masked>",
  "qh_chu_ho": "CH",
  "ischu_ho": "1",
  "dq_flags": "TINH_LECH_XA",
  "sync_date": "2026-11-10T11:10:37.193931"
}
```

**Ví dụ `409 Conflict` đã che dữ liệu:**
```json
{
  "status_code": 409,
  "detail": "Xung đột định danh: Phát hiện 2 công dân cùng có số định danh đã cung cấp",
  "tier_xung_dot": "SO_DINH_DANH",
  "ma_tim_kiem": "<masked>",
  "candidates": [
    {
      "ma_cd": "<masked-1>",
      "so_dinh_danh": "<masked>",
      "ho_ten": "<masked>",
      "ngay_sinh": "<masked>",
      "dia_chi_day_du": "<masked>"
    },
    {
      "ma_cd": "<masked-2>",
      "so_dinh_danh": "<masked>",
      "ho_ten": "<masked>",
      "ngay_sinh": "<masked>",
      "dia_chi_day_du": "<masked>"
    }
  ]
}
```

---

### 4.2. API 2: Tra cứu theo lô — `POST /api/v1/ca-nhan/tra-cuu-lo`

- **Scope yêu cầu**: `READ_BATCH` (chỉ Master Key; Readonly Key trả `403`).
- **Request Body (`BatchLookupRequest`)**:
  - `ma_danh_sach`: Mảng chuỗi (`List[str]`), tối đa **`1,000`** phần tử. Gửi từ `1,001` phần tử trở lên → **`422 Unprocessable Entity`**.
- **Quy tắc thẩm định từng phần tử & giữ 1-1 thứ tự đầu ra**:
  - Từng phần tử trong `ma_danh_sach` được kiểm tra:
    1. Chuỗi rỗng hoặc chỉ khoảng trắng → `status = "INVALID"`, `ly_do = "Mã tra cứu rỗng hoặc chỉ chứa khoảng trắng"`.
    2. Sau `.strip()` dài hơn `30` ký tự → `status = "INVALID"`, `ly_do = "Mã tra cứu vượt quá 30 ký tự cho phép"`.
    3. Chứa khoảng trắng ở giữa hoặc ký tự ngoài `[A-Za-z0-9_-]` → `status = "INVALID"`, `ly_do = "Mã tra cứu chứa khoảng trắng hoặc ký tự không hợp lệ"`.
    4. Trùng với một mã hợp lệ đã xuất hiện trước đó trong cùng lô (tính từ lần thứ 2 trở đi) → `status = "INVALID"`, `ly_do = "Mã bị trùng lặp trong lô (tính từ lần xuất hiện thứ 2)"`.
  - Chỉ tập mã hợp lệ duy nhất (`so_hop_le`) mới được đưa xuống PostgreSQL chạy tối đa 3 câu SQL `= ANY(%s)` theo 3 tầng (`ma_cd` → `ma_cd_old` → `so_dinh_danh`).
  - Mảng `results[]` trả về **đúng 1-1 theo số lượng và vị trí** client đã gửi (`len(results) == tong_so_yeu_cau`).
- **Cấu trúc thống kê Response & Audit Log**:
  - `tong_so_yeu_cau` = Tổng phần tử client gửi.
  - `so_khong_dat` = Số phần tử `INVALID`.
  - `so_hop_le` = Số mã hợp lệ đem đi tra cứu (`tong_so_yeu_cau - so_khong_dat`).
  - `so_tim_thay` (`FOUND`) / `so_xung_dot` (`CONFLICT`) / `so_khong_thay` (`NOT_FOUND`).
  - Audit Log (`c360.api_audit_log`) ghi `so_ban_ghi_tra_ve = so_tim_thay`.

#### Ví dụ Request & Response thực tế:
```bash
curl -s -X POST "http://20.2.252.69:8000/api/v1/ca-nhan/tra-cuu-lo" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: ${C360_MASTER_API_KEY}" \
  -d '{
    "ma_danh_sach": [
      "FIXTURE_CURRENT",
      "FIXTURE_CURRENT",
      "",
      "ABC_QUA_30_KY_TU_123456789012345",
      "FIXTURE_CONFLICT",
      "KHONG_CO_999"
    ]
  }'
```
Kết quả trả về (`200 OK`, đo thực tế ~`1.86ms`):
- `tong_so_yeu_cau: 6`, `so_khong_dat: 3`, `so_hop_le: 3`, `so_tim_thay: 1`, `so_xung_dot: 1`, `so_khong_thay: 1`
- `results[0]`: `status="FOUND"`, `matched_tier="MA_CD"`, `data={...}`
- `results[1]`: `status="INVALID"`, `ly_do="Mã bị trùng lặp trong lô (tính từ lần xuất hiện thứ 2)"`
- `results[2]`: `status="INVALID"`, `ly_do="Mã tra cứu rỗng hoặc chỉ chứa khoảng trắng"`
- `results[3]`: `status="INVALID"`, `ly_do="Mã tra cứu vượt quá 30 ký tự cho phép"`
- `results[4]`: `status="CONFLICT"`, `matched_tier="SO_DINH_DANH"`, `candidates=[...]`
- `results[5]`: `status="NOT_FOUND"`

---

### 4.3. API 3: Tìm kiếm công dân theo Họ tên & Ngày sinh — `GET /api/v1/ca-nhan/tim-kiem`

- **Scope yêu cầu**: `SEARCH` (cả Master Key và Readonly Key đều dùng được).
- **Query Params**:
  - `ho_ten` (**bắt buộc**, `string`): Họ tên **đầy đủ** (có dấu hoặc không dấu, viết hoa/thường tùy ý). Thiếu param này → `422`; truyền toàn khoảng trắng → **`400 Bad Request`**. Hệ thống tự chuyển qua `remove_vietnamese_diacritics` để khớp chính xác `ho_ten_unsigned = %s`.
  - `ngay_sinh` (tùy chọn, `string`): Định dạng `YYYY`, `YYYYMM` hoặc `YYYYMMDD`; năm trong `[1850..2100]` và tháng/ngày phải hợp lệ theo lịch. Sai định dạng hoặc lịch (vd `199013`, `20230229`) → **`400 Bad Request`**.
  - `ma_tinh` (tùy chọn, `string`): Bắt buộc đúng `^\d{3}$`; giá trị như `ABC`, `01`, `0001` → **`400 Bad Request` trước khi truy vấn DB**.
  - `page` (mặc định `1`, `>= 1`), `page_size` (mặc định `20`, `1..100`).
  - `cursor_ma_cd` (tùy chọn): Cursor dòng cuối trang trước. Khi dùng cursor, `page` phải bằng `1`; response trả `pagination_mode`, `has_more`, `next_cursor_ma_cd`.
- **Tối ưu truy vấn**:
  - Với `YYYY` / `YYYYMM`, API dịch sang truy vấn khoảng `ngay_sinh >= 'YYYY' AND ngay_sinh < 'YYYY+1'` để Postgres chạy Index Range Scan trực tiếp trên cả 2 cột của `ix_c360_ttcn_hoten_ngaysinh` thay vì rơi vào Heap Filter do collation `en_US.utf8`.
  - Luôn tính đủ `total` (`SELECT count(*)`) và `total_pages`, sắp xếp theo `ma_cd ASC`.
  - Page/OFFSET bị giới hạn bởi `SEARCH_MAX_OFFSET` (mặc định `1000`). Trang sâu phải dùng keyset `cursor_ma_cd`.

#### Lệnh test bằng fixture lấy động từ DB (không ghi PII vào tài liệu):
```bash
# Đủ dấu + khoảng trắng thừa + lọc theo năm sinh 4 số + mã tỉnh
curl -sG "http://20.2.252.69:8000/api/v1/ca-nhan/tim-kiem" \
  -H "X-API-Key: ${C360_READONLY_API_KEY}" \
  --data-urlencode "ho_ten=${C360_TEST_FULL_NAME}" \
  --data-urlencode "ngay_sinh=${C360_TEST_BIRTH_YEAR}" \
  --data-urlencode "ma_tinh=${C360_TEST_PROVINCE}" \
  --data-urlencode "page=1" \
  --data-urlencode "page_size=10"
```

---

### 4.4. API 4: Lấy danh sách bản ghi thay đổi (CDC Stream) — `GET /api/v1/ca-nhan/thay-doi`

- **Scope yêu cầu**: `CDC_STREAM` (chỉ Master Key; Readonly Key trả `403`).
- **Query Params**:
  - `tu_thoi_diem` (tùy chọn, ISO 8601, vd `2026-11-13T04:00:00` hoặc có `Z` / `+07:00`): Mốc thời gian bắt đầu đồng bộ (`l.sync_date >= tu_thoi_diem`). Nếu bỏ trống (lần đầu và không có cursor), trả từ bản ghi sớm nhất hiện có trong `c360.c360_change_log` (hiện có dữ liệu từ `2026-11-11 07:51`). Truyền chuỗi rỗng hoặc sai định dạng → **`400 Bad Request`**.
  - `cursor_sync_date` (tùy chọn, ISO 8601) + `cursor_ma_cd` (tùy chọn, `string`): Cặp con trỏ Keyset lấy từ `next_cursor` của trang trước.
    - **Quy tắc nghiêm ngặt**: Phải truyền **đủ cả 2** tham số cursor hoặc **bỏ trống cả 2**. Truyền thiếu 1 trong 2 → **`400 Bad Request`**.
  - `limit` (mặc định `100`, `1..1000`): Số bản ghi mỗi trang.
- **2 cơ chế đảm bảo toàn vẹn dữ liệu**:
  1. **Chặn phải an toàn (`SAFE_MARGIN_SECONDS = 120` giây)**: Chỉ trả về các bản ghi có `l.sync_date <= clock_timestamp() - interval '120 seconds'` nhằm tránh bỏ sót dữ liệu ở vùng đang xử lý micro-batch (`07_c360_queue_consumer.py`).
  2. **Đồng bộ cả sự kiện Xóa cứng (`thao_tac = 'U'` vs `'D'`)**:
     - `thao_tac = "U"`: Hồ sơ được thêm mới hoặc cập nhật → trường `data` chứa đầy đủ 25 trường `CongDanModel`.
     - `thao_tac = "D"`: Công dân bị **xóa cứng khỏi `c360.thong_tin_ca_nhan`** (giảm do mất / `GT`,`GM`,`GG`,`GK` / hết hiệu lực duyệt) → trường `data` là `null`, client dùng `ma_cd` và `sync_date` để xóa đồng bộ ở hệ thống đích.

**Ví dụ `200 OK` thực tế chứa sự kiện Xóa cứng `'D'` (`tu_thoi_diem=2026-11-13T04:03:41.659&limit=2`):**
```json
{
  "so_ban_ghi": 2,
  "safe_margin_seconds": 120,
  "tu_thoi_diem": "2026-11-13T04:03:41.659000",
  "has_more": true,
  "next_cursor": {
    "cursor_sync_date": "2026-11-13T04:03:41.659203",
    "cursor_ma_cd": "<masked-cursor>"
  },
  "items": [
    {
      "ma_cd": "<masked-delete>",
      "thao_tac": "D",
      "sync_date": "2026-11-13T04:03:41.659174",
      "data": null
    },
    {
      "ma_cd": "<masked-upsert>",
      "thao_tac": "D",
      "sync_date": "2026-11-13T04:03:41.659203",
      "data": null
    }
  ]
}
```

---

## 5. Kịch Bản Kiểm Thử Nâng Cao (Test Checklist)

Bạn có thể chạy trực tiếp bằng script [test_c360_api.py](file:///c:/Users/ADMIN/Desktop/Datahub/streaming_pipeline/scripts/test_c360_api.py) hoặc kiểm thử từng case qua Swagger/Postman/PowerShell theo bảng sau:

### 5.1. Ma trận Test Case nên kiểm tra kỹ thêm
| STT | Nhóm Test | Thao tác kiểm thử | Kết quả mong đợi |
|---|---|---|---|
| 1 | **Auth** | Gọi API không có header `X-API-Key` | `401 Unauthorized` |
| 2 | **Auth** | Dùng key chỉ có scope `READ_SINGLE,SEARCH` gọi `/tra-cuu-lo` và `/thay-doi` | `403 Forbidden` + ghi dòng `403` vào `c360.api_audit_log` |
| 3 | **API 1** | Tra fixture mã hiện tại, mã cũ và số định danh duy nhất lấy động từ DB | Lần lượt ra `200 OK` và đối soát đúng cùng một hồ sơ |
| 4 | **API 1** | Tra fixture số định danh bị trùng lấy động từ DB | `409 Conflict` kèm đủ số lượng `candidates` |
| 5 | **API 1** | Tra mã tổng hợp chắc chắn không tồn tại | `404 Not Found` |
| 6 | **API 2** | Gửi lô có cùng fixture với khoảng trắng và lặp lại | Phần tử 1 `FOUND`, phần tử 2 `INVALID` do trùng sau `.strip()` |
| 7 | **API 2** | Gửi lô trộn 100% mã lỗi (`""`, `"   "`, dài 31 ký tự, `"AB CD"`) | `200 OK`, `so_hop_le = 0`, `so_khong_dat = 4`, không query DB |
| 8 | **API 2** | Gửi `1,001` mã | `422 Unprocessable Entity` |
| 9 | **API 3** | Gọi thiếu `ho_ten` (chỉ truyền `ngay_sinh=1990`) | `422 Unprocessable Entity` (chặn tuyệt đối full scan) |
| 10 | **API 3** | Gọi `ho_ten` không đầy đủ | `200 OK`, `total = 0` theo quy ước khớp full họ tên |
| 11 | **API 3** | Gọi fixture tên với `YYYY`, `YYYYMM`, `YYYYMMDD` và tỉnh hợp lệ | `200 OK`; fixture phải xuất hiện trong tập kết quả phù hợp |
| 12 | **API 3** | Gọi `ma_tinh=ABC`, `ngay_sinh=199013`, hoặc OFFSET vượt giới hạn | `400 Bad Request`; không chạy truy vấn nặng |
| 13 | **API 4** | Chỉ truyền `cursor_sync_date` hoặc chỉ truyền `cursor_ma_cd` | `400 Bad Request` |
| 14 | **API 4** | Truyền `tu_thoi_diem` thuộc tương lai hoặc trong vòng `< 120s` gần nhất | `200 OK`, `so_ban_ghi = 0`, `has_more = false` |
| 15 | **API 4** | Kéo trang 1 rồi dùng `next_cursor` gọi trang 2 | Không trùng `(sync_date, ma_cd)` giữa hai trang |
| 16 | **Audit** | Kiểm tra audit sau khi gọi API | Đủ status; endpoint động là `{ma}`, `params._redacted=true`, không có raw identifier/PII |

### 5.2. Script PowerShell nhanh để chạy vòng lặp phân trang API 4 từ máy ngoài
```powershell
$base = "http://20.2.252.69:8000"
$headers = @{ "X-API-Key" = $env:C360_MASTER_API_KEY }

# Kéo 2 trang đầu tiên từ mốc 2026-11-13T04:03:41 (cả 'U' và 'D')
$p1 = Invoke-RestMethod "$base/api/v1/ca-nhan/thay-doi?tu_thoi_diem=2026-11-13T04:03:41&limit=5" -Headers $headers
$p1.items | Select-Object ma_cd, thao_tac, sync_date

if ($p1.has_more) {
    $cDate = [uri]::EscapeDataString($p1.next_cursor.cursor_sync_date)
    $cId   = [uri]::EscapeDataString($p1.next_cursor.cursor_ma_cd)
    $p2 = Invoke-RestMethod "$base/api/v1/ca-nhan/thay-doi?tu_thoi_diem=2026-11-13T04:03:41&cursor_sync_date=$cDate&cursor_ma_cd=$cId&limit=5" -Headers $headers
    $p2.items | Select-Object ma_cd, thao_tac, sync_date
}
```

### 5.3. Truy vấn kiểm chứng trên PostgreSQL sau khi test
```sql
-- 1. Kiểm tra 20 lượt ghi Audit Log gần nhất
SELECT id, client_name, endpoint, http_method, status_code, so_ban_ghi_tra_ve, thoi_gian_xu_ly_ms, params, created_at
FROM c360.api_audit_log
ORDER BY id DESC
LIMIT 20;

-- 2. Thống kê theo endpoint và status code
SELECT endpoint, status_code, COUNT(*) AS luot_goi, ROUND(AVG(thoi_gian_xu_ly_ms), 2) AS avg_ms
FROM c360.api_audit_log
GROUP BY endpoint, status_code
ORDER BY endpoint, status_code;

-- 3. Kiểm tra phân bổ Upsert ('U') và Tombstone xóa cứng ('D') trên c360_change_log
SELECT thao_tac, COUNT(*), MIN(sync_date), MAX(sync_date)
FROM c360.c360_change_log
GROUP BY thao_tac;
```

---

## 6. Ghi chú Vận hành Dịch vụ trên Azure VM (`20.2.252.69`)

- **Kiểm tra tiến trình & log API**:
  ```bash
  ss -tulpn | grep 8000
  tail -f /home/azureuser/streaming_pipeline/api/api.log
  ```
- **Khởi động lại khi cần**:
  ```bash
  pkill -f "uvicorn|streaming_pipeline.api.run_server" || true
  cd /home/azureuser
  setsid python3 -u -m streaming_pipeline.api.run_server > /home/azureuser/streaming_pipeline/api/api.log 2>&1 < /dev/null &
  ```
- **Chạy lại bộ E2E test tự động trên VM**:
  ```bash
  python3 /home/azureuser/streaming_pipeline/scripts/test_c360_api.py
  ```

