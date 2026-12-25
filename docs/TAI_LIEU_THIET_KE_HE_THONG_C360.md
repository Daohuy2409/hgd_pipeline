TÌM HIỂU & THIẾT KẾ HỆ THỐNG ĐỒNG BỘ DỮ LIỆU CÔNG DÂN C360

---

## Mục lục

- [Thông tin Hạ tầng & Kết nối Hệ thống](#thông-tin-hạ-tầng--kết-nối-hệ-thống)
- [I. Tổng quan](#i-tổng-quan)
  - [1. Mục tiêu bài toán](#1-mục-tiêu-bài-toán)
  - [2. Đặc thù hệ thống & Lý do lựa chọn giải pháp](#2-đặc-thù-hệ-thống--lý-do-lựa-chọn-giải-pháp)
  - [3. Luồng xử lý tổng quan (End-to-End Flow)](#3-luồng-xử-lý-tổng-quan-end-to-end-flow)
  - [4. Danh sách công việc ban đầu (High-level Tasks)](#4-danh-sách-công-việc-ban-đầu-high-level-tasks)
- [II. Chi tiết từng phần](#ii-chi-tiết-từng-phần)
  - [1. Vùng Staging / Mirror (Full Load + CDC/Kafka)](#1-vùng-staging--mirror-full-load--cdckafka)
  - [2. Xây dựng Job Full Load](#2-xây-dựng-job-full-load)
  - [3. Xây dựng luồng Khử trùng & Chuẩn hóa](#3-xây-dựng-luồng-khử-trùng--chuẩn-hóa)
  - [4. Đối soát 3 tầng & BI Dashboard](#4-đối-soát-3-tầng--bi-dashboard)
  - [5. Xây dựng API tra cứu thông tin cá nhân](#5-xây-dựng-api-tra-cứu-thông-tin-cá-nhân)
    - [5.1. Kiến trúc phục vụ & Danh sách Endpoint](#51-kiến-trúc-phục-vụ--danh-sách-endpoint)
    - [5.2. Xác thực, Phân quyền & API Key](#52-xác-thực-phân-quyền--api-key)
    - [5.3. Quy tắc cốt lõi của 4 API nghiệp vụ](#53-quy-tắc-cốt-lõi-của-4-api-nghiệp-vụ)
    - [5.4. Tối ưu hiệu năng, Bảo vệ DB & Audit Log](#54-tối-ưu-hiệu-năng-bảo-vệ-db--audit-log)
    - [5.5. Hướng dẫn kiểm thử nhanh (cURL)](#55-hướng-dẫn-kiểm-thử-nhanh-curl)

---

## Thông tin Hạ tầng & Kết nối Hệ thống

- **Máy chủ triển khai (Azure VM):** `20.2.252.69` (`2 vCPU`, `8 GB RAM`, Docker network `datahub-infra_default`)

| Thành phần | Địa chỉ kết nối / Web UI | Tài khoản & Thông số chính |
|---|---|---|
| **PostgreSQL 16** (`postgres`) | Host: `20.2.252.69`<br>Port: `5432`<br>DB: `datahub` | • **Admin**: `vss_admin` / Mật khẩu: `[REDACTED_PASSWORD]`<br>• **Chỉ đọc BI**: `grafana_reader` / Mật khẩu: `[REDACTED_PASSWORD]`<br>• Schemas: `vss`, `mirror`, `c360` |
| **Grafana BI** (`grafana`) | Web UI: `http://20.2.252.69:8088` | • **Tài khoản**: `admin`<br>• **Mật khẩu**: `[REDACTED_PASSWORD]`<br>• Dashboards: `/d/adrnk99`, `/d/c360-dq-gold`, `/d/c360-sync-gold` |
| **REST API C360** (`FastAPI`) | Base URL: `http://20.2.252.69:8000`<br>Swagger: `http://20.2.252.69:8000/docs`<br>ReDoc: `http://20.2.252.69:8000/redoc` | • Header: `X-API-Key`<br>• **Master Key**: `${C360_MASTER_API_KEY}`<br>• **Readonly Key**: `${C360_READONLY_API_KEY}` |
| **Apache Kafka** (`kafka`) | Bootstrap: `20.2.252.69:9094`<br>Kafka-UI: `http://20.2.252.69:8080`<br>Debezium Connect: `http://20.2.252.69:8083` | • Cluster: `azure-cdc-cluster` (`apache/kafka:3.9.0` KRaft)<br>• Web UI: Truy cập trực tiếp, không yêu cầu mật khẩu<br>• Security: `PLAINTEXT` |
| **Apache Spark** (`spark-job`) | Web UI: `http://20.2.252.69:4040`<br>*(chỉ mở khi job Spark đang chạy)* | • Master: `local[2]` (`SPARK_MODE=local`, gộp Master + Worker vào 1 JVM)<br>• Image: `apache/spark:3.5.0-python3`<br>• RAM cấp: `driver=3g`, `executor=3g` |

---

## I. Tổng quan

### 1. Mục tiêu bài toán

Lấy dữ liệu nhân khẩu từ bảng nguồn `ho_gd_nhankhau` để chuẩn hóa thành hồ sơ công dân duy nhất (`thong_tin_ca_nhan`), phục vụ **REST API tra cứu thông tin cá nhân** và **BI Dashboard**.

---

### 2. Đặc thù hệ thống & Lý do lựa chọn giải pháp

| Đặc thù hệ thống | Thách thức đặt ra | Giải pháp lựa chọn |
|---|---|---|
| **Quy mô lớn & Cập nhật liên tục** | Bảng nguồn `ho_gd_nhankhau` có khoảng **138 triệu dòng** (**111 cột**), có Primary Key Index, chia nhiều Partition theo `ma_tinh` và phát sinh giao dịch thêm/sửa/xóa thường xuyên; dữ liệu tra cứu cần luôn mới. | Dùng **CDC (Debezium + Kafka)** để bắt sự kiện thay đổi theo thời gian thực. |
| **Tách bạch dữ liệu lịch sử & biến động** | Không thể đẩy toàn bộ 138 triệu dòng lịch sử qua Kafka vì quá nặng và dễ gây nghẽn Message Queue. | Dùng **1 Job Batch Full Load** chạy 1 lần nạp thẳng dữ liệu lịch sử vào vùng Staging (`mirror`), sau đó **CDC/Kafka** chỉ nối tiếp các biến động phát sinh từ thời điểm bắt đầu pipeline. |
| **Dữ liệu trùng & không sạch** | • Trên nguồn, 1 công dân có thể xuất hiện ở nhiều hộ gia đình khác nhau hoặc nằm ở trạng thái đã báo giảm (chết, chuyển đi) / chưa duyệt.<br>• Dữ liệu nhập tay nhiều lỗi định dạng (CCCD/CMND, ngày sinh, SĐT, họ tên) và danh mục địa bàn hành chính biến động (sáp nhập tỉnh/xã, mã hết hạn). | • Lọc nghiệp vụ và khử trùng để mỗi công dân chỉ giữ **1 bản ghi hiệu lực mới nhất**.<br>• Chuẩn hóa định dạng và quy đổi theo bảng danh mục chuẩn. |
| **Đối soát dữ liệu (Data Reconciliation)** | Cần đối soát liên tục giữa các tầng để bảo đảm chính xác tuyệt đối, nhưng không thể chạy Full Scan 138 triệu dòng liên tục vì sẽ gây quá tải DB nguồn. | Kết hợp **2 chế độ đối soát**:<br>1. **Hàng ngày (Incremental):** Chỉ kiểm tra nhanh tập dữ liệu biến động trong ngày.<br>2. **Hàng tuần / sau Full Load (Full Check):** Chạy vào khung giờ thấp điểm (ban đêm / cuối tuần) để rà soát toàn bảng và phát hiện sự kiện `DELETE` bị rơi rớt (vì đối soát ngày chỉ quét theo `modify_date`, bản ghi bị xóa sẽ không có `modify_date`). |

---

### 3. Luồng xử lý tổng quan (End-to-End Flow)

```mermaid
flowchart LR
    SRC["Bảng nguồn (vss)<br/>ho_gd_nhankhau"] -->|"Job Full Load + CDC/Kafka"| MIR["Vùng Staging / Mirror<br/>(Bronze Layer)"]
    MIR -->|"Chuẩn hóa & Khử trùng<br/>(Full Load + Near Real-time/phút)"| GOLD["c360.thong_tin_ca_nhan<br/>(Gold Layer: 1 người / 1 bản ghi)"]
    GOLD --> API["REST API Tra cứu"]
    GOLD --> BI["BI Dashboard"]
    SRC -.->|"Đối soát 2 chế độ"| RECON["Job Đối soát"]
    MIR -.-> RECON
    GOLD -.-> RECON
```

**Tóm tắt luồng:** Bảng nguồn (`vss`) → Job Full Load + CDC/Kafka đẩy vào Vùng Staging / Mirror (**Bronze Layer**) → Chuẩn hóa & Khử trùng (Full Load lần đầu + Near Real-time theo phút) vào bảng `thong_tin_ca_nhan` (**Gold Layer** – 1 bản ghi / 1 người) → Phục vụ **API Tra cứu**, **BI Dashboard** và **Job Đối soát**.

---

### 4. Danh sách công việc ban đầu (High-level Tasks)

1. **Khởi tạo vùng Staging (`mirror`) & Full Load:** Dựng bảng Staging và xây dựng Job Full Load nạp dữ liệu lịch sử từ bảng nguồn cùng các bảng danh mục.
2. **Dựng luồng CDC (`Debezium + Kafka`):** Bắt sự kiện thay đổi (`INSERT` / `UPDATE` / `DELETE`) từ bảng nguồn đẩy vào vùng Staging nối tiếp ngay sau Full Load.
3. **Xây dựng luồng Chuẩn hóa & Khử trùng (`Staging -> Gold`):** Đưa dữ liệu sang `thong_tin_ca_nhan` (1 người / 1 dòng), hỗ trợ cả chạy Full Load ban đầu và cập nhật **Near Real-time** khi có biến động.
   > *Tại sao là Near Real-time?* Vì các thao tác khử trùng, join danh mục và gộp nhiều biến động liên tiếp của cùng 1 công dân cần khoảng gần 1 phút để xử lý gom lô ổn định.
4. **Xây dựng Job Đối soát 2 chế độ (`Nguồn <-> Staging <-> thong_tin_ca_nhan`):** Đối soát biến động hàng ngày và đối soát tổng thể hàng tuần.
5. **Xây dựng đầu ra khai thác:** REST API tra cứu thông tin cá nhân và BI Dashboard theo dõi nhân khẩu & chất lượng dữ liệu.

---

## II. Chi tiết từng phần

### 1. Vùng Staging / Mirror (`Full Load + CDC/Kafka`)

#### 1.1. Lựa chọn nền tảng lưu trữ: RDBMS vs. Lakehouse (S3 + Iceberg)

Dựa trên SLA Near Real-time và chi phí truy vấn, bài toán so sánh giữa hai phương án:

| Tiêu chí | Lakehouse (`S3 + Iceberg`) | RDBMS (cùng hệ quản trị đích) |
|---|---|---|
| **Hành vi với CDC từng giây** | CDC bắn sự kiện liên tục từng giây trong khi luồng chuẩn hóa chạy mỗi 1 phút/lần → sinh ra hàng trăm nghìn file Parquet nhỏ và phải xóa file nhỏ khi chuẩn hóa (do Parquet bất biến). | Ghi/cập nhật trực tiếp từng dòng qua Upsert/Delete, không phát sinh bài toán rác file nhỏ. |
| **Hiệu năng & Chi phí I/O** | Không tận dụng được thế mạnh nén batch lớn của S3; gây nghẽn I/O và làm job đọc chậm vì phải quản lý quá nhiều file nhỏ. | Tận dụng được **B-Tree Index & Trigger** để rút gọn phạm vi chuẩn hóa (khi 1 công dân biến động chỉ cần lấy đúng `ma_cd` đó). |
| **Kiến trúc ELT & Mạng** | Cần kéo dữ liệu qua lại giữa Storage/Compute và RDBMS phục vụ API. | Bảng đích `thong_tin_ca_nhan` bắt buộc nằm trên RDBMS để phục vụ REST API; đặt `mirror` trên cùng RDBMS giúp toàn bộ chuẩn hóa và đối soát chạy **In-Database ELT**, loại bỏ chi phí truyền dữ liệu qua mạng. |

> **Kết luận:** **RDBMS** là lựa chọn tối ưu cho vùng Staging/Mirror của bài toán này.

#### 1.2. Thiết kế DDL, Khóa & Index cho vùng Mirror

- **Cấu trúc bảng:** Giữ nguyên toàn bộ cột nghiệp vụ giống bảng nguồn `ho_gd_nhankhau`, đồng thời bổ sung cột `sync_date` phục vụ vận hành và truy vết.
- **Dạng bảng phẳng (không chia Partition theo `ma_tinh`):** Khóa định danh duy nhất của 1 dòng nhân khẩu là `(ma_cd, ma_ho_gd)`. Trong PostgreSQL / Oracle, nếu chia partition theo `ma_tinh`, mọi Unique Index bắt buộc phải chứa thêm cột `ma_tinh` → thiết kế bảng phẳng để quản lý khóa duy nhất `(ma_cd, ma_ho_gd)` gọn và chính xác.
- **Chiến lược khởi tạo Index & Trigger (tối ưu hiệu năng):**
  1. Chỉ tạo Unique Index `(ma_cd, ma_ho_gd)` **sau khi Job Full Load lần đầu chạy xong** để tối đa hóa tốc độ ghi hàng loạt.
  2. Tạo **Index trên cột `modify_date`** để Job Đối soát ngày chỉ quét phạm vi `modify_date >= hôm nay`, tránh Full Table Scan.
  3. Chỉ tạo **Trigger CDC hàng đợi** sau khi đã chuẩn hóa xong dữ liệu lịch sử sang bảng `c360` để tránh đẩy ngược toàn bộ dữ liệu lịch sử vào queue (tương tự nguyên tắc tránh đẩy lịch sử vào Kafka).

---

### 2. Xây dựng Job Full Load

#### 2.1. Quy trình chạy bảo đảm hội tụ dữ liệu (Data Convergence)

```mermaid
flowchart LR
    S1["1. Bật Debezium Source<br/>(bắt WAL log vào Kafka Topic)"] --> S2["2. Chạy Spark Full Load<br/>(chia partition theo ma_tinh<br/>+ lưu full_load_checkpoint)"]
    S2 --> S3["3. Tạo Unique Index & Index modify_date<br/>trên bảng Mirror"]
    S3 --> S4["4. Bật JDBC Sink Connector<br/>(đọc bù toàn bộ WAL phát sinh<br/>trong lúc chạy Full Load)"]
    S4 --> S5["Đạt trạng thái Data Convergence"]
```

- **Khả năng phục hồi khi lỗi (`Checkpoint`):** Job Full Load chia luồng đọc/nạp theo từng partition `ma_tinh` kết hợp ghi nhận tiến độ vào bảng `full_load_checkpoint`. Nếu job gặp sự cố giữa chừng, khi chạy lại chỉ tiếp tục từ partition chưa hoàn thành thay vì chạy lại từ đầu.
- **Không thất lạc biến động trong lúc chạy:** Vì Debezium Source đã thu thập WAL log vào Kafka ngay từ trước bước 2, nên khi bật JDBC Sink ở bước 4, toàn bộ thay đổi phát sinh trong thời gian chạy Full Load sẽ được bù đắp chính xác để đạt trạng thái **Data Convergence**.

#### 2.2. Cấu hình theo tài nguyên thực tế

- **Quy mô dữ liệu nguồn giả lập:** `~31 triệu` bản ghi sinh đúng theo yêu cầu.
- **Tài nguyên máy chủ:** `2 vCPU`, `8 GB RAM`, dung lượng RAM trống an toàn dành cho Spark khoảng **`~5.2 GB`**.
- **Phương án tối ưu:** Gộp **Master + Worker vào 1 JVM duy nhất** để dồn tối đa bộ nhớ RAM khả dụng cho quá trình thực thi Job Full Load.

---

### 3. Xây dựng luồng Khử trùng & Chuẩn hóa

#### 3.1. Tiền xử lý bảng danh mục (ĐBHC, Dân tộc, Quốc tịch)

| Danh mục | Vấn đề dữ liệu thô | Cách xử lý tối ưu |
|---|---|---|
| **Địa bàn hành chính (`DBHC`)** | Có nhiều bản ghi mang mã cũ trước đợt sáp nhập 2025; cột `ma_dbhc_sn` trong danh mục gốc lưu nhiều mã cũ nối nhau bởi dấu `;`. Nếu giữ nguyên và dùng `REGEXP` để join sẽ rất chậm. | Tạo bảng map mới với dữ liệu được **làm phẳng (flatten)** từng mã gắn với mã mới tương ứng, kết hợp **Index** để tra cứu nhanh. |
| **Quốc tịch** | Dữ liệu nhân khẩu thô lẫn lộn cả mã chữ và mã số. | **Phẳng hóa** thành bảng lookup chung đưa mọi biến thể mã về chuẩn thống nhất. |
| **Dân tộc** | Danh mục tồn tại các bản ghi đã hết hạn từ năm 2016. | **Phẳng hóa** danh mục để tra cứu cả mã lịch sử lẫn mã hiện hành. |

#### 3.2. Chuẩn hóa & Khử trùng In-Database

- Thực hiện lọc bản ghi hợp lệ, khử trùng lấy dòng mới nhất theo `ma_cd`, chuẩn hóa trường dữ liệu và gắn cờ lỗi chất lượng (`ngay_sinh_loi`, `khong_so_dinh_danh`,...) rồi lưu vào bảng đích `thong_tin_ca_nhan`.
- Chạy bằng **Stored Procedure trực tiếp trong Database** nhằm loại bỏ chi phí truyền tải hàng chục triệu bản ghi qua lại như khi đẩy qua Spark.

#### 3.3. Cơ chế cập nhật Near Real-time (1 phút/lần) & Bảng điều khiển

```mermaid
flowchart LR
    M["mirror.vss_ho_gd_nhankhau"] -->|"Trigger I/U/D<br/>(đổi ma_cd -> ghi cả cũ & mới)"| Q["c360.change_queue"]
    Q -->|"Mỗi 1 phút: cắt lô cố định<br/>(SELECT ... FOR UPDATE)"| SP["Stored Procedure chuẩn hóa<br/>& kiểm tra c360.sync_control"]
    SP -->|"UPSERT / DELETE"| C360["c360.thong_tin_ca_nhan"]
    SP -->|"Xóa queue đã xong + ghi log"| LOG["c360.sync_log"]
```

- **Thu thập biến động qua Trigger & Queue:** Tạo Trigger `INSERT / UPDATE / DELETE` trên bảng `mirror` nhân khẩu để ghi `ma_cd` thay đổi vào `change_queue` (trường hợp đổi `ma_cd` sẽ đẩy cả `ma_cd` cũ và `ma_cd` mới).
- **Xử lý theo lô & chống tranh chấp:** Procedure định kỳ chạy mỗi 1 phút lấy 1 số lượng cố định các `ma_cd` duy nhất từ `change_queue` để bảo đảm thời gian chạy ổn định. Nếu vì lý do nào đó lượt chạy trước sau 1 phút vẫn chưa hoàn tất, sử dụng **`SELECT ... FOR UPDATE`** để khóa điều phối, tránh hai phiên chạy chồng chéo gây tranh chấp dữ liệu. Sau khi xử lý xong thì xóa queue đã cắt và ghi `sync_log`.

> **Tại sao tách qua Queue thay vì nhét thẳng logic chuẩn hóa vào Trigger?**
> 1. Logic chuẩn hóa + join danh mục + khử trùng nặng đặt trong Trigger sẽ làm chậm **JDBC Sink** và dễ gây nghẽn hàng đợi nếu một `ma_cd` xử lý lâu.
> 2. Cho phép **gộp nhiều biến động liên tiếp** của cùng 1 `ma_cd` trong khoảng 1 phút thành 1 lần chuẩn hóa duy nhất.

> **Cơ chế tạm dừng an toàn khi chạy lại Full Load (`c360.sync_control`):**
> - Nếu chạy thủ công bằng cách tắt job Near Real-time khi chạy Full Load bảng `c360` sẽ mất thời gian và dễ quên. Thay vào đó, sử dụng bảng điều khiển `c360.sync_control`: khi Job Full Load `c360` bắt đầu chạy chỉ cần cập nhật `tam_dung = 'Y'`, job 1 phút sẽ tự đọc cờ này và bỏ qua lượt chạy.
> - Riêng trường hợp chạy lại Full Load cho bảng `mirror.nhankhau`, cần tắt cả **Trigger** trên `mirror` và **Kafka JDBC Sink** để tránh Trigger phát sinh đẩy toàn bộ dữ liệu lịch sử vào queue.

#### 3.4. Thiết kế DDL bảng đích `c360.thong_tin_ca_nhan` & Bảng điều khiển

- **Bảng chính `c360.thong_tin_ca_nhan`:**
  - `ma_cd`: Primary Key (1 bản ghi = 1 công dân duy nhất).
  - **Chỉ đánh đúng 3 Index tra cứu sau:**
    1. Partial Index `ma_cd_old` (`WHERE ma_cd_old IS NOT NULL`) — phục vụ tra cứu mã cũ.
    2. Partial Index `so_dinh_danh` (`WHERE so_dinh_danh IS NOT NULL`) — phục vụ tra cứu CCCD 12 số.
    3. Composite Index `(ho_ten_unsigned, ngay_sinh)` — phục vụ tìm kiếm theo họ tên & ngày sinh.
  > *Tại sao chỉ đánh 3 Index này?* Vì các cột trên gần như là dữ liệu bất biến của một công dân. Nhờ không đánh index lên các cột hay thay đổi (SĐT, địa chỉ, `sync_date`...), các cập nhật Near Real-time sẽ tận dụng được cơ chế **HOT Update (Heap-Only Tuple)** của PostgreSQL mà không phải cập nhật lại cây B-Tree.
- **3 bảng điều khiển & hàng đợi:** `c360.change_queue`, `c360.sync_log`, `c360.sync_control`.

![Dữ liệu thực tế bảng vàng c360.thong_tin_ca_nhan và các bảng schema c360 trên DBeaver](./images/dbeaver_c360_thong_tin_ca_nhan.jpg)
*Hình: Dữ liệu thực tế bảng vàng `c360.thong_tin_ca_nhan` và danh mục các bảng trong schema `c360` trên DBeaver.*

#### 3.5. Thiết kế riêng cho API lấy danh sách bản ghi thay đổi

- **Nghiệp vụ:** Trả về các bản ghi thay đổi từ mốc thời gian yêu cầu đến hiện tại, chỉ lấy các bản ghi có `sync_date <= now() - 120s`.
- **2 quy tắc cốt lõi:**
  1. **Tính duy nhất:** Nếu một công dân thay đổi thông tin nhiều lần trong khoảng thời gian lấy dữ liệu, API chỉ trả về **1 bản ghi mới nhất** của công dân đó.
  2. **Ngưỡng an toàn (`sync_date <= now() - 120s`):** Loại trừ các bản ghi mới cập nhật trong vòng 120 giây gần nhất để không đọc chạm vào vùng đang được luồng Near Real-time xử lý / commit cùng thời điểm.
- **Giải pháp phân trang bằng Cursor `(sync_date, ma_cd)`:**
  - **Tại sao không dùng `OFFSET N LIMIT M`?** Thứ nhất, `OFFSET` càng sâu thì DB càng phải quét lại từ đầu và bỏ qua `N` dòng trước đó rất chậm. Thứ hai, nếu 1 bản ghi ở trang 1 vừa được cập nhật, `sync_date` của nó bị đẩy xuống cuối danh sách khiến trang tiếp theo bị **trượt và bỏ sót 1 dòng**.
  - **Tại sao Cursor phải gồm cặp `(sync_date, ma_cd)`?** Vì cùng một thời điểm `sync_date` có thể có rất nhiều công dân thay đổi đồng thời; nếu không có thêm `ma_cd` để phân biệt thứ tự phụ thì các lần gọi trang sau sẽ trả về trùng dữ liệu với trang trước.
- **Tách bảng riêng `c360.change_log` (bảo vệ HOT Update):**
  - Nếu đánh Index `(sync_date, ma_cd)` trực tiếp trên bảng chính `thong_tin_ca_nhan`, do luồng Near Real-time cập nhật `sync_date` liên tục mỗi phút, index trên cột này sẽ **phá vỡ hoàn toàn cơ chế HOT Update** của PostgreSQL, buộc DB phải sửa lại cây B-Tree khổng lồ (`~600 MB`) liên tục mỗi phút, gây phình Index (**Index Bloat**) và giảm mạnh tốc độ ghi.
  - Do đó tách riêng bảng nhẹ:
    ```sql
    CREATE TABLE c360.change_log (
        ma_cd       VARCHAR(30) PRIMARY KEY,
        sync_date   TIMESTAMP NOT NULL
    );
    CREATE INDEX ix_c360_change_log_cursor ON c360.change_log (sync_date ASC, ma_cd ASC);
    ```
  - **Cơ chế ghi:** Khi một bản ghi được insert/update vào bảng chính, Stored Procedure (trong luồng Near Real-time) thực hiện upsert vào `change_log` với mốc `sync_date` mới nhất. Nếu công dân bị xóa khỏi bảng chính, Procedure cũng xóa luôn khỏi `change_log`.

---

### 4. Đối soát 3 tầng & BI Dashboard

#### 4.1. Hai bài toán kỹ thuật cần giải quyết khi đối soát

1. **Độ trễ do biến động (Streaming Lag):** Ở bất kỳ giây nào khi pipeline đang chạy, luôn có thể có một vài bản ghi đang nằm trên Kafka hoặc trong `change_queue` chưa kịp nạp tới bảng đích.
2. **Bài toán hiệu năng:** Tránh tuyệt đối việc chạy Table Full Scan bừa bãi trên các bảng lớn vì có thể gây quá tải toàn hệ thống DB.

#### 4.2. Chi tiết 2 chế độ đối soát

| Tiêu chí | Đối soát hàng ngày (Daily Incremental) | Đối soát hàng tuần (Weekly Full Check) |
|---|---|---|
| **Thời điểm & Phạm vi** | Chạy hàng ngày trên tập dữ liệu điều chỉnh trong ngày:<br>`modify_date >= [đầu ngày T-1] AND modify_date < [đầu ngày T]` | Chạy định kỳ vào cuối tuần (thấp điểm), quét toàn bộ bảng với chặn phải:<br>`modify_date <= now() - 120s` |
| **VSS ↔ Mirror** | • So khớp tổng số bản ghi phát sinh trong ngày.<br>• So sánh mốc `modify_date` mới nhất.<br>• Kiểm tra không thất lạc bản ghi qua CDC (**chỉ tiêu: 0 dòng**). | • So khớp tổng số dòng toàn thể.<br>• So sánh hàm băm **`BIT_XOR(hashtext(...))`** từng trường trên toàn bộ **15 phân vùng tỉnh** (**chỉ tiêu: 15/15 tỉnh khớp 100%**). |
| **Mirror ↔ C360** | • Đếm số công dân hợp lệ biến động và kiểm tra 100% đã nạp/cập nhật lên C360.<br>• Kiểm tra các hồ sơ hủy / giảm tử đã bị xóa sạch khỏi C360 (**chỉ tiêu: 0 dòng rác sót lại**). | • Kiểm tra tính duy nhất khử trùng.<br>• Quét kiểm tra **100% công dân** lấy đúng mã hộ có `modify_date` mới nhất.<br>• Đảm bảo không có bản ghi mồ côi (**Zero Orphans**). |
| **Báo cáo & Minh chứng** | Trích xuất ngẫu nhiên các bản ghi biến động trong ngày để minh chứng việc chuẩn hóa họ tên, làm sạch CCCD/SĐT và gắn cờ `DQ_FLAGS`. | • Thống kê báo cáo Chất lượng dữ liệu: tỷ lệ sạch (`Clean`) và tỷ lệ vi phạm chi tiết theo **9 nhóm cờ lỗi**.<br>• Trích xuất mẫu công dân đa hộ (`>= 2 hộ`) để minh chứng C360 luôn lấy dòng mới nhất. |

#### 4.3. BI Dashboard

##### a. Thiết kế tầng dữ liệu BI: Data Marts + Cập nhật vi sai (Delta Hook)

- **Vấn đề nếu Grafana query trực tiếp lên bảng Gold (`c360.thong_tin_ca_nhan`):**
  - Việc dựng các View đọc trực tiếp từ `c360.thong_tin_ca_nhan` với quy mô hàng chục triệu bản ghi, mỗi lần mở hoặc auto-refresh dashboard sẽ kích hoạt hàng loạt câu lệnh `COUNT(*) ... GROUP BY` **Full Table Scan** đồng thời — vừa tải chậm, vừa tranh chấp CPU/I/O trực tiếp với luồng chuẩn hóa Near Real-time và REST API tra cứu trên máy chủ `2 vCPU / 8 GB RAM`.
- **Giải pháp phân tách 2 nhóm nguồn dữ liệu cho BI (đọc qua user riêng `grafana_reader` chỉ có quyền `SELECT`):**
  - **7 bảng BI Data Marts tổng hợp sẵn (Pre-aggregated):** Tách dữ liệu nhân khẩu & chất lượng thành 7 bảng nhẹ theo đúng chiều phân tích để mọi panel trên Grafana truy vấn trong vài mili-giây:
    - *Nhóm Nhân khẩu & Định danh (5 bảng):* `bi_kpi_tong_hop` (KPI tổng hợp toàn quốc), `bi_nhom_tuoi_gioi_tinh`, `bi_dan_toc_thieu_so`, `bi_dia_ban_tinh`, `bi_dia_ban_xa`.
    - *Nhóm Chất lượng dữ liệu (2 bảng):* `bi_chat_luong_tong_quan` (9 nhóm cờ lỗi `dq_flags`), `bi_chat_luong_theo_tinh`.
  - **2 View giám sát vận hành (`v_bi_sync_monitoring`, `v_bi_reconciliation_history`):** Đọc trực tiếp từ `c360_sync_log` và `c360_reconciliation_log` vì dữ liệu log rất nhỏ, vừa truy vấn tức thì vừa bảo đảm hiển thị real-time tiến độ micro-batch và lịch sử đối soát.
- **Cơ chế cập nhật vi sai trong `sp_c360_apply_queue`:**
  - Trước khi upsert/delete vào `c360.thong_tin_ca_nhan`, Stored Procedure chụp snapshot trạng thái **CŨ (`tmp_old_c360`, dấu `-1`)** của riêng các `ma_cd` phát sinh biến động trong batch.
  - Sau khi chuẩn hóa ra trạng thái **MỚI (`tmp_latest_ranked`, dấu `+1`)**, Procedure tính phần chênh lệch **Delta (`MỚI - CŨ`)** ngay trên bảng tạm và cộng dồn vào cả 7 bảng BI Data Marts trong **cùng một Transaction**. Nhờ đó, khi công dân đổi tỉnh/xã, cập nhật CCCD hoặc bị báo giảm, số liệu ở địa bàn cũ và mới tự động nhảy theo Near Real-time mà **không cần scan lại bảng chính**.
- **An toàn khi khởi tạo hoặc đồng bộ lại (`tam_dung = 'Y'`):** Khi chạy nạp gốc ban đầu hoặc resync lại BI Mart, quy trình đóng van `c360.c360_sync_control.tam_dung = 'Y'`, đợi các batch đang chạy hoàn tất, tổng hợp lại từ `c360.thong_tin_ca_nhan` qua **1 lượt quét duy nhất (single scan)** rồi mở lại `tam_dung = 'N'` để tránh race condition (đếm trùng hoặc sót biến động).


##### b. Phân tách Dashboard & Chuẩn hóa Trực quan hóa (Grafana)

| Dashboard (`UID`) | Đối tượng & Mục tiêu | Các nhóm Panel (`Row`) | Refresh |
|---|---|---|---|
| **Thông tin cá nhân & Nhân khẩu**<br>(`adrnk99`) | Khai thác cơ cấu dân số, giấy tờ định danh, độ tuổi, dân tộc và phân bổ địa bàn (lọc theo `${ma_tinh}`) | 1. **Tổng quan địa bàn đang chọn:** 4 Stat KPI (Tổng công dân, CCCD 12 số, CMND 9 số, Chưa định danh).<br>2. **Cơ cấu nhân khẩu và định danh:** Donut tỷ lệ giấy tờ (`${ma_tinh}`), Bar nhóm tuổi & giới tính (Toàn quốc).<br>3. **Dân tộc và địa bàn cư trú:** Cơ cấu dân tộc, Top dân tộc thiểu số (Toàn quốc), Top 15 xã/phường (`${ma_tinh}`), Bảng tình trạng định danh theo tỉnh/thành phố. | `30s` |
| **Chất lượng dữ liệu**<br>(`c360-dq-gold`) | Theo dõi độ sạch dữ liệu và **9 nhóm lỗi `dq_flags`** trên toàn quốc hoặc theo từng tỉnh | 1. **Tổng quan chất lượng dữ liệu:** Tổng số bản ghi, Dữ liệu sạch, Bản ghi có lỗi, Tỷ lệ dữ liệu sạch (%).<br>2. **Phân tích lỗi theo địa bàn:** Donut sạch vs. lỗi (`${ma_tinh}`), Cơ cấu 9 nhóm lỗi (`${ma_tinh}`), Xếp hạng tỷ lệ lỗi theo tỉnh, Ma trận chi tiết lỗi theo tỉnh/thành phố. | `30s` |
| **Giám sát đồng bộ & Đối soát**<br>(`c360-sync-gold`) | Vận hành luồng CDC / `c360` và theo dõi kết quả đối soát 3 tầng `VSS – Mirror – C360` | 1. **Sức khỏe đồng bộ và đối soát:** Queue đang chờ, BI mart cập nhật lần cuối, Batch thất bại, Độ lệch đối soát gần nhất.<br>2. **Hiệu năng micro-batch:** Độ trễ xử lý (`ms`) và số bản ghi xử lý theo batch.<br>3. **Nhật ký vận hành:** 20 micro-batch gần nhất.<br>4. **Đối soát ba tầng:** Lịch sử đối soát `VSS – Mirror – C360`. | `30s` |

![Giao diện Dashboard Thông tin cá nhân & Nhân khẩu trên Grafana](./images/grafana_c360_nhan_khau.jpg)
*Hình: Giao diện trực quan hóa Dashboard C360 Gold - Thông tin cá nhân & Nhân khẩu (`adrnk99`) trên Grafana.*


---

### 5. Xây dựng API tra cứu thông tin cá nhân

#### 5.1. Kiến trúc phục vụ & Danh sách Endpoint

REST API đọc trực tiếp từ **Gold Layer `c360.thong_tin_ca_nhan`** trên PostgreSQL, tuyệt đối không truy vấn ngược về bảng nguồn `vss` hoặc vùng `mirror`.

```mermaid
flowchart LR
    CLIENT["Client / Postman / curl"] -->|"X-API-Key"| API["FastAPI v1.1.0<br/>2 Uvicorn Workers"]
    API --> AUTH["Auth Cache 60s<br/>SHA-256 API Key + Scope"]
    AUTH --> KEYS["c360.api_keys"]
    API -->|"Connection Pool<br/>Statement Timeout 10s"| GOLD["c360.thong_tin_ca_nhan"]
    API -->|"Cursor (sync_date, ma_cd)"| CHANGE["c360.c360_change_log"]
    API -->|"Async Queue<br/>không lưu raw PII"| AUDIT["c360.api_audit_log"]
```

| Endpoint | Method | Scope yêu cầu | Mục đích |
|---|---|---|---|
| `/health` | `GET` | Không yêu cầu key | Kiểm tra API và kết nối PostgreSQL |
| `/api/v1/ca-nhan/{ma}` | `GET` | `READ_SINGLE` | Tra cứu 1 công dân theo 3 tầng định danh |
| `/api/v1/ca-nhan/tra-cuu-lo` | `POST` | `READ_BATCH` | Tra cứu tối đa 1.000 mã, giữ đúng thứ tự 1-1 với request |
| `/api/v1/ca-nhan/tim-kiem` | `GET` | `SEARCH` | Tìm chính xác theo full họ tên, kết hợp ngày sinh/tỉnh và phân trang |
| `/api/v1/ca-nhan/thay-doi` | `GET` | `CDC_STREAM` | Cấp luồng thay đổi `U/D` cho hệ thống đích đồng bộ vi sai |
| `/docs`, `/redoc`, `/openapi.json` | `GET` | Không yêu cầu key | Swagger, ReDoc và OpenAPI Contract |

> **Nguyên tắc trả dữ liệu:** API chỉ trả 25 trường chuẩn trong `CongDanModel`; các cột gốc phục vụ xử lý nội bộ (`*_goc`, `modify_date_moi_nhat`,...) không đi ra ngoài response.

---

#### 5.2. Xác thực, Phân quyền & API Key

Xác thực qua header **`X-API-Key`** (hệ thống băm SHA-256 so khớp với bảng `c360.api_keys`, cache RAM 60s). Thiếu/sai key trả `401 Unauthorized`; không đủ quyền trả `403 Forbidden`.

| Scopes được cấp | Quyền gọi Endpoint | Giá trị `X-API-Key` kiểm thử |
|---|---|---|
| `ALL`, `READ_SINGLE`, `READ_BATCH`, `SEARCH`, `CDC_STREAM` | Toàn quyền gọi 4 API | `${C360_MASTER_API_KEY}` |

---

#### 5.3. Quy tắc cốt lõi của 4 API nghiệp vụ

1. **API 1 — Tra cứu đơn lẻ (`GET /api/v1/ca-nhan/{ma}`):**
   - Tra tuần tự 3 tầng định danh: `ma_cd` (khóa chính) → `ma_cd_old` (mã cũ) → `so_dinh_danh` (CCCD 12 số).
   - Khớp 1 bản ghi trả `200 OK`; khớp nhiều bản ghi (do dữ liệu nguồn trùng) trả **`409 Conflict`** kèm danh sách ứng viên; không tìm thấy trả `404 Not Found`.
2. **API 2 — Tra cứu theo lô (`POST /api/v1/ca-nhan/tra-cuu-lo`):**
   - Giới hạn tối đa **1.000 mã/lô**, bắt buộc kiểu chuỗi (`StrictStr`).
   - Validate độc lập từng mã: rỗng, quá 30 ký tự, sai định dạng hoặc lặp lại (tính từ lần 2) được đánh dấu `INVALID` nhưng **không làm hỏng cả lô**.
   - Query gộp bằng toán tử `= ANY(%s)` (tối đa 3 câu SQL/lô thay vì 1.000 query riêng). Kết quả trả về giữ đúng thứ tự 1-1 với request kèm thống kê `FOUND / CONFLICT / NOT_FOUND / INVALID`.
3. **API 3 — Tìm kiếm họ tên (`GET /api/v1/ca-nhan/tim-kiem`):**
   - Bắt buộc tham số `ho_ten` (tự động bỏ dấu, viết hoa để khớp Index `ho_ten_unsigned`); không tìm gần đúng để tránh Full Scan.
   - Hỗ trợ lọc thêm: `ngay_sinh` (`YYYY`, `YYYYMM`, `YYYYMMDD` - kiểm tra lịch hợp lệ) và `ma_tinh` (3 số).
   - Phân trang an toàn: trang nông dùng `page`/`page_size`, trang sâu (`OFFSET > 1000`) tự chuyển sang **Keyset Cursor (`cursor_ma_cd`)** để tránh suy giảm hiệu năng.
4. **API 4 — Luồng thay đổi CDC (`GET /api/v1/ca-nhan/thay-doi`):**
   - Sử dụng cặp Cursor **`(cursor_sync_date, cursor_ma_cd)`** đọc từ bảng nhẹ `c360.c360_change_log`.
   - Giới hạn cận an toàn **`safe_margin = 120 giây`** (`sync_date <= now() - 120s`) để không đọc chạm vào dữ liệu micro-batch đang xử lý đồng thời.
   - Event `U` trả dữ liệu mới; Event `D` trả bản ghi đã xóa với `data: null`

---

#### 5.4. Tối ưu hiệu năng, Bảo vệ DB & Audit Log

- **Bảo vệ Database:**
  - Connection Pool: `min=3, max=12` connection/worker (tối đa 24 kết nối, an toàn trong ngưỡng `max_connections=100` của Postgres).
  - Áp đặt timeout nghiêm ngặt: `statement_timeout = 10s` (hủy câu SQL vượt quá 10s), `lock_timeout = 2s`, timeout chờ connection pool = 3s (trả `503` nếu hệ thống bận).
- **Audit Log an toàn & Khử PII:**
  - Ghi Audit bất đồng bộ qua **Thread-safe Queue** trong RAM (flush định kỳ mỗi 2s hoặc 50 dòng xuống `c360.api_audit_log`), không làm tăng độ trễ của response API.
  - **Khử PII tuyệt đối:** Không ghi raw họ tên, CCCD, cursor; IP client chỉ lưu dải subnet (`/24` hoặc `/64`).

---

#### 5.5. Hướng dẫn kiểm thử nhanh (cURL)

Có thể kiểm thử trực quan qua Swagger UI tại **`http://20.2.252.69:8000/docs`** hoặc chạy các lệnh `curl` mẫu sau:

```bash
# 1. Health Check
curl -s "http://20.2.252.69:8000/health"

# 2. API 1: Tra cứu đơn lẻ theo mã
curl -s -H "X-API-Key: ${C360_MASTER_API_KEY}"   "http://20.2.252.69:8000/api/v1/ca-nhan/0000100056"

# 3. API 2: Tra cứu theo lô (tối đa 1.000 mã)
curl -s -X POST "http://20.2.252.69:8000/api/v1/ca-nhan/tra-cuu-lo"   -H "X-API-Key: ${C360_MASTER_API_KEY}"   -H "Content-Type: application/json"   -d '{"ma_danh_sach": ["0000000001", "0000000002", "0000000003"]}'

# 4. API 3: Tìm kiếm theo họ tên & ngày sinh
curl -s -G "http://20.2.252.69:8000/api/v1/ca-nhan/tim-kiem"   -H "X-API-Key: ${C360_READONLY_API_KEY}"   --data-urlencode "ho_ten=VÕ VĂN PHONG"   --data-urlencode "ngay_sinh=19760113"   --data-urlencode "ma_tinh=079"   --data-urlencode "page_size=10"

# 5. API 4: Luồng thay đổi CDC
curl -s -G "http://20.2.252.69:8000/api/v1/ca-nhan/thay-doi"   -H "X-API-Key: ${C360_MASTER_API_KEY}"   --data-urlencode "limit=10"
```

