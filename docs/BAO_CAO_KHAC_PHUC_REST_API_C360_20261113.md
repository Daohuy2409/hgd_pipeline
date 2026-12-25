# Báo cáo khắc phục và triển khai C360 REST API v1.1.0

**Ngày thực hiện:** 13/11/2026  
**Môi trường:** production `20.2.252.69:8000`  
**Trạng thái:** đã triển khai, regression đạt, health `UP`, DB `CONNECTED`.

## 1. Các thay đổi đã triển khai

### Bảo mật và riêng tư

- Bỏ mật khẩu/API key mặc định khỏi source, test, SQL seed và tài liệu; runtime dùng `.env.c360` quyền `0600`.
- Bỏ CORS wildcard; origin cross-site chỉ được phép khi khai báo `CORS_ORIGINS`.
- Audit chuẩn hóa endpoint động thành `/api/v1/ca-nhan/{ma}`; tham số định danh chỉ giữ trạng thái `provided`/precision, không giữ raw value.
- Địa chỉ client trong audit được ẩn theo subnet IPv4 `/24` hoặc IPv6 `/64`.
- Tắt Uvicorn raw access log và thay bằng log `method + route template + status + duration`; kiểm tra sau triển khai có `0` raw request line và `0` unsafe structured route.
- Khử PII audit lịch sử trong một transaction:
  - Tổng audit tại thời điểm chạy: `1.188` dòng.
  - `562` dòng params cũ được redaction.
  - `667` endpoint động được chuẩn hóa.
  - `1.188` client IP được ẩn danh.
  - Còn lại `0` dòng params chưa có `_redacted=true`.
- Script test không còn in fixture định danh/họ tên và kết nối DB test dùng transaction read-only.

### Hợp đồng đầu vào

- `ma_tinh` bắt buộc đúng `^\d{3}$`; giá trị như `ABC`, `01`, `0001` trả `400` trước DB.
- `ngay_sinh` được kiểm tra ngày/tháng thực theo lịch; `199013`, `20230229` trả `400`.
- Batch dùng `StrictStr`; phần tử số không còn bị ép thành chuỗi và trả `422`.
- CDC kiểm tra định dạng `cursor_ma_cd`.

### Hiệu năng và khả năng chịu tải

- Thêm keyset pagination cho search qua `cursor_ma_cd`, cùng `has_more` và `next_cursor_ma_cd`.
- Chặn OFFSET lớn hơn `SEARCH_MAX_OFFSET=1000`; client phải chuyển sang cursor cho trang sâu.
- PostgreSQL `statement_timeout=10s`, `lock_timeout=2s`, connect timeout `5s`.
- Pool mỗi worker đổi từ `min=5/max=20` thành `min=3/max=12`, có semaphore chờ tối đa `3s` và cảnh báo khi chờ trên `250ms`.
- Connection có `application_name=c360_rest_api`; sau triển khai quan sát đúng `6` connection idle cho hai worker.
- Giữ `2` Uvicorn worker phù hợp máy `2 vCPU`; giới hạn concurrency `40` mỗi worker.
- Bổ sung GZip cho response trên `1KB` và header `Server-Timing` đo end-to-end tại server.
- API được đưa vào `resume_pipeline.sh`, tự khởi động lại sau reboot bằng runtime env.

## 2. Kết quả regression production

Toàn bộ nhóm sau đạt:

- Health và OpenAPI `v1.1.0`.
- Auth `401`, scope `403`.
- Tra cứu đơn ba tầng, `404`, `400`, conflict `409`.
- Batch hỗn hợp, giữ thứ tự 1-1, giới hạn 1.000 và strict type.
- Search chuẩn hóa tên, ngày/tỉnh hợp lệ, ngày/tỉnh sai, chặn deep OFFSET và cursor không trùng trang.
- CDC half-cursor, safe margin, phân trang và tombstone `D`.
- Audit mới có `_redacted=true`, endpoint không chứa identifier.

Kiểm tra từ máy ngoài sau triển khai:

| Hạng mục | Kết quả |
|---|---|
| `/health` | HTTP `200` |
| `Server-Timing` | Có, ví dụ `app;dur=1.19` |
| OpenAPI version | `1.1.0` |
| Search có `cursor_ma_cd` | Có |

## 3. Benchmark production sau khắc phục

Benchmark chạy từ chính VM để tập trung đo service/DB, có tải giới hạn và không phải stress test tới điểm gãy.

| Kịch bản | n / concurrency | Thành công | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|---:|
| Tra cứu đơn | 150 / 20 | 150/150 | 46,59 ms | 152,72 ms | 183,01 ms | 193,68 ms |
| Batch 100 | 30 / 5 | 30/30 | 316,31 ms | 642,94 ms | 660,54 ms | 660,54 ms |
| Batch 1.000 | 10 / 2 | 10/10 | 750,43 ms | 1.473,16 ms | 1.473,16 ms | 1.473,16 ms |
| Search theo tên | 30 / 5 | 30/30 | 52,02 ms | 98,22 ms | 113,93 ms | 113,93 ms |
| Từ chối tỉnh sai | 50 / 10 | 50/50 trả 400 | 11,14 ms | 21,55 ms | 25,90 ms | 25,90 ms |
| CDC limit 1.000 | 20 / 5 | 20/20 | 2.119,46 ms | 2.922,06 ms | 2.928,62 ms | 2.928,62 ms |

Không tạo index production mới: sau validation sớm, cursor và pool/timeout, search p95 còn khoảng `98ms`. Việc tạo index bổ sung trên khoảng 28,5 triệu dòng chưa có lợi ích đủ rõ để chấp nhận chi phí build/IO production.

## 4. Vận hành và rollback

- Source production đã được cập nhật tại `/home/azureuser/streaming_pipeline`.
- Runtime secret: `/home/azureuser/streaming_pipeline/.env.c360`, mode `0600`; không nằm trong backup source.
- Backup mới đã loại secret, env, log và bytecode: `/home/azureuser/backups/c360-api-1.1.0-sanitized-20261113T0552.tgz`, mode `0600`.
- Instance staging cổng `18000`, candidate, helper và backup pre-deploy chứa source cũ đã bị xóa.
- Log HTTP cũ chứa raw URL bị xoay khi restart và không được đưa vào backup.

## 5. Kết quả xoay vòng API Key

- Đã sinh hai key mới trực tiếp trên server; plaintext không xuất hiện trong source, log, tài liệu hoặc kết quả terminal.
- Key mới được lưu tại `/home/azureuser/streaming_pipeline/.api_keys.v2`, permission `0600`.
- Trước khi chốt, key mới đạt đủ `7/7` case scope: Master Single/Batch/CDC, Readonly Single/Search và Readonly bị chặn Batch/CDC.
- Sau khi kiểm tra đạt, đúng `2` hash cũ được chuyển `is_active = FALSE`; DB còn đúng `2 active / 2 inactive`.
- API được restart để xóa Auth Cache `60s`; lượt verify sau restart tiếp tục đạt `7/7`, health `UP`, DB `CONNECTED`.
- File `.api_keys.v2` được loại khỏi source control và backup sanitized.

Phạm vi hiện tại giữ nguyên cơ chế kết nối HTTP theo yêu cầu vận hành; không triển khai thêm HTTPS trong đợt này.
