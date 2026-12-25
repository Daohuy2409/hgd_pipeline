# Báo cáo kiểm thử C360 REST API

**Ngày kiểm thử:** 13/11/2026  
**Môi trường:** `http://20.2.252.69:8000`, PostgreSQL 16.15  
**Phạm vi:** hợp đồng API, xác thực/phân quyền, bốn API nghiệp vụ, đối soát DB, audit và hiệu năng có giới hạn  
**Kết luận:** chức năng lõi hoạt động, nhưng **chưa đạt điều kiện nghiệm thu hiệu năng và bảo mật**.

> Các vấn đề trong báo cáo này đã được xử lý ở bản `v1.1.0`; xem [BAO_CAO_KHAC_PHUC_REST_API_C360_20261113.md](BAO_CAO_KHAC_PHUC_REST_API_C360_20261113.md).

## 1. Nguyên tắc và giới hạn kiểm thử

- Dữ liệu kiểm thử được chọn trực tiếp từ `c360.thong_tin_ca_nhan`; báo cáo chỉ lưu số liệu tổng hợp, không lưu mã cá nhân, số định danh, họ tên, điện thoại hoặc email.
- Kết nối kiểm tra DB dùng transaction `READ ONLY` và kết thúc bằng `ROLLBACK`.
- Các request nghiệp vụ vẫn tạo bản ghi trong `c360.api_audit_log` theo đúng thiết kế của hệ thống. Đây là tác động có chủ đích duy nhất lên dữ liệu.
- Không sửa dữ liệu Gold, change log, API key hoặc cấu hình production.
- Không tìm thấy trường hợp trùng `ma_cd_old` trong dữ liệu live, vì vậy nhánh xung đột `ma_cd_old` cần một fixture riêng ở staging.
- Đây là lượt tải có giới hạn, không phải stress test tới điểm gãy và không xác lập công suất production tối đa.

## 2. Quy mô dữ liệu và điều kiện kiểm thử

| Hạng mục | Kết quả quan sát |
|---|---:|
| `c360.thong_tin_ca_nhan` | khoảng 28.496.566 bản ghi |
| `c360.c360_change_log` | khoảng 242.009 bản ghi tại thời điểm khảo sát |
| OpenAPI | 5 operation: health và 4 API nghiệp vụ |
| Fixture mã hiện tại | Có |
| Fixture mã cũ duy nhất | Có |
| Fixture số định danh duy nhất | Có |
| Fixture số định danh xung đột | Có |
| Fixture `ma_cd_old` xung đột | Không có trên live |

Các index chính đã quan sát gồm khóa chính `ma_cd`, index họ tên/ngày sinh, index `ma_cd_old`, index số định danh và index cursor của change log.

## 3. Kết quả kiểm thử chức năng

| Nhóm | Kết quả | Ghi chú |
|---|---|---|
| Health và OpenAPI | PASS | `/health` trả `UP`, DB `CONNECTED`; hợp đồng có đủ 4 API nghiệp vụ |
| Xác thực | PASS | Thiếu/sai key trả 401 |
| Phân quyền | PASS | Key chỉ đọc được phép tra cứu; batch và CDC bị chặn 403 |
| Tra cứu đơn | PASS | Đạt với mã hiện tại, mã cũ, số định danh duy nhất, 404, dữ liệu vào sai và xung đột 409 |
| Đối soát tra cứu đơn với DB | PASS | Các trường trả về khớp DB; response không làm lộ trường nguồn hậu tố `_goc` |
| Tra cứu lô | PASS | Lô rỗng, lô hỗn hợp, giữ đúng thứ tự 1-1, biên 1.000 và vượt 1.000 |
| Tra cứu lô - kiểu dữ liệu | WARN | Phần tử số được Pydantic ép thành chuỗi thay vì từ chối |
| Tìm kiếm | PASS một phần | Chuẩn hóa tên, năm/tháng/ngày sinh, phân trang và lọc tỉnh hợp lệ đúng |
| Tìm kiếm - ngày không hợp lệ | WARN | `YYYYMM=199013` được nhận và trả rỗng thay vì 400 |
| Tìm kiếm - tỉnh không hợp lệ | FAIL | `ma_tinh=ABC` không bị từ chối; kiểm tra lặp 5 lần có 2 lần timeout trên 30 giây, 3 lần còn lại khoảng 16,87 giây, 2,74 giây và 2,83 giây |
| Tìm kiếm - trang vượt cuối | WARN | Kết quả đúng nhưng một lần mất khoảng 17,66 giây |
| CDC | PASS | Kiểm tra nửa cursor, thời gian bắt đầu rỗng, biên limit, safe margin, phân trang cursor, timezone và tombstone `D` |
| Audit trạng thái | PASS | Ghi nhận 200/400/403/404/409; 401/422 không đi qua audit nghiệp vụ theo thiết kế hiện tại |
| Audit riêng tư | WARN nghiêm trọng | Bản ghi gần nhất còn chứa tham số định danh động/raw trong `endpoint` hoặc `params` |
| Trạng thái sau kiểm thử | PASS | Dịch vụ tiếp tục `UP`, DB `CONNECTED` |

## 4. Kết quả hiệu năng đầu-cuối

Thời gian dưới đây được đo từ máy kiểm thử tới khi nhận xong response. `c` là mức đồng thời; `ok/err` là số request thành công/lỗi.

| Kịch bản | n / c | ok / err | p50 | p95 | p99 | max | Throughput |
|---|---:|---:|---:|---:|---:|---:|---:|
| Tra cứu đơn | 50 / 1 | 50 / 0 | 46,26 ms | 47,51 ms | 295,82 ms | 295,82 ms | 19,48 req/s |
| Tra cứu đơn | 100 / 10 | 100 / 0 | 75,24 ms | 180,31 ms | 356,06 ms | 356,60 ms | 102,56 req/s |
| Tra cứu đơn | 150 / 20 | 150 / 0 | 73,84 ms | 146,94 ms | 351,16 ms | 355,02 ms | 247,41 req/s |
| Batch 100 mã | 30 / 5 | 30 / 0 | 100,57 ms | 2.391,35 ms | 2.678,55 ms | 2.678,55 ms | 11,20 req/s |
| Batch 1.000 mã | 10 / 2 | 10 / 0 | 494,88 ms | 12.360,06 ms | 12.360,06 ms | 12.360,06 ms | 0,75 req/s |
| Tìm theo tên | 30 / 5 | 30 / 0 | 252,28 ms | 1.647,76 ms | 2.929,35 ms | 2.929,35 ms | 6,55 req/s |
| CDC limit 1.000 - lượt đầu | 20 / 5 | 19 / 1 | 1.537,05 ms | 2.822,87 ms | 2.822,87 ms | 2.822,87 ms | 0,61 req/s |
| CDC limit 1.000 - chạy lại | 20 / 5 | 20 / 0 | 1.294,94 ms | 8.391,35 ms | 8.933,37 ms | 8.933,37 ms | 1,93 req/s |

Lỗi đơn lẻ ở lượt CDC đầu không tái hiện trong lượt chạy lại, nên chưa kết luận là lỗi khả dụng lặp lại. Tuy nhiên p95 gần 8,4 giây cho thấy tail latency không ổn định.

## 5. Thời gian ghi trong audit phía server

| Endpoint | n | Trung bình | p95 | Lớn nhất |
|---|---:|---:|---:|---:|
| Tra cứu đơn | 309 | 2,06 ms | 5,62 ms | 26,38 ms |
| Batch | 44 | 16,73 ms | 60,36 ms | 70,36 ms |
| Tìm kiếm | 38 | 2.107,58 ms | 3.351,82 ms | 53.317,89 ms |
| CDC | 26 | 264,48 ms | 566,75 ms | 655,15 ms |

Chênh lệch lớn giữa thời gian audit trong handler và thời gian đầu-cuối, đặc biệt ở batch/CDC, cho thấy phép đo hiện tại chưa bao phủ toàn bộ thời gian chờ trước handler, dependency xác thực, chờ connection pool, serialize response và truyền mạng. Nên bổ sung middleware đo end-to-end tại server.

## 6. Phân tích truy vấn tìm kiếm

Hai truy vấn được chạy bằng `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` trong transaction chỉ đọc:

| Truy vấn | Execution | Shared hit | Shared read | Kế hoạch chính |
|---|---:|---:|---:|---|
| Trang sâu theo họ tên | 1.217,31 ms | 6.075 | 21.081 | Bitmap Index Scan → Bitmap Heap Scan → Sort → Limit |
| Tên + `ma_tinh=ABC` | 15,02 ms | 18.104 | 0 | Bitmap Index Scan → Bitmap Heap Scan → Aggregate; loại 8.928 dòng |

Trang sâu có chi phí đọc và sort rõ rệt do dùng `OFFSET`. Ngược lại, truy vấn tỉnh không hợp lệ chỉ khoảng 15 ms khi chạy trực tiếp, nhưng API có thể mất hơn 30 giây. Kết hợp với audit search có giá trị lớn nhất 53,3 giây, bằng chứng nghiêng về nghẽn ở tầng ứng dụng/tài nguyên dùng chung hơn là riêng câu SQL này.

## 7. Vấn đề cần xử lý theo ưu tiên

### P0 - Bảo vệ dữ liệu và bí mật

1. Không ghi thẳng họ tên, mã tra cứu hoặc cursor vào audit; thay bằng loại tham số, hash có salt hoặc giá trị đã che.
2. Chuyển API sang HTTPS trước khi truyền API key và dữ liệu cá nhân qua mạng.
3. Loại API key/mật khẩu mặc định đang nằm trong mã nguồn/tài liệu kiểm thử; chuyển sang secret manager hoặc biến môi trường và xoay vòng các secret đã lộ.

### P1 - Ổn định hiệu năng

1. Điều tra connection pool/worker tại đúng thời điểm search bị treo; ghi thêm thời gian chờ lấy connection, thời gian query và thời gian serialize riêng biệt.
2. Thêm statement timeout phía API và cơ chế hủy truy vấn khi client đã timeout.
3. Thay phân trang sâu bằng keyset pagination (`ma_cd > last_ma_cd`) thay cho `OFFSET`.
4. Cân nhắc index phục vụ mẫu lọc thực tế, ví dụ `(ho_ten_unsigned, ma_tinh, ma_cd)` và biến thể với ngày sinh; chỉ tạo sau khi xác nhận bằng `EXPLAIN` trên workload đại diện.
5. Rà lại CDC limit 1.000 và batch 1.000 vì tail latency lần lượt tới khoảng 8,93 giây và 12,36 giây.

### P2 - Siết hợp đồng đầu vào và kiểm thử

1. Validate `ma_tinh` theo `^\d{3}$` và trả 400 trước khi truy vấn DB.
2. Parse `ngay_sinh` theo lịch thực, không chỉ kiểm tra độ dài/ký tự.
3. Dùng strict string cho các phần tử batch nếu không muốn ép kiểu số thành chuỗi.
4. Tạo fixture staging cho xung đột `ma_cd_old`.
5. Tách smoke, functional, integration và performance thành các suite có assertion/exit code rõ ràng; không in dữ liệu cá nhân vào log test.

## 8. Tiêu chí chạy lại đề xuất

- Toàn bộ input sai nêu trên trả 400 ổn định.
- Không còn raw PII/identifier trong audit.
- Không có timeout ở search, batch hoặc CDC trong ba lượt chạy liên tiếp với cùng cấu hình tải.
- Chốt SLO trước khi đánh giá pass/fail hiệu năng; tối thiểu nên theo dõi p50/p95/p99, error rate và saturation của worker/connection pool.
- Đối soát lại dữ liệu DB và xác nhận transaction kiểm tra vẫn `READ ONLY`/`ROLLBACK`.

