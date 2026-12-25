# TỔNG QUAN KIẾN TRÚC PIPELINE: HỘ GIA ĐÌNH - NHÂN KHẨU (HDG -> C360 -> BI & API)

Tài liệu này trình bày **bức tranh tổng quan (High-Level Overview)** của toàn bộ luồng dữ liệu để làm kim chỉ nam trong quá trình xây dựng từng thành phần của hệ thống.

---

## 1. Bức tranh Tổng quan 4 Chặng (High-Level Data Flow)

Toàn bộ pipeline đi qua **4 chặng chính** từ dữ liệu thô ở hệ thống nguồn cho tới các dịch vụ đầu ra:

```mermaid
flowchart LR
    subgraph S1["CHẶNG 1: HỆ THỐNG NGUỒN (HDG)"]
        direction TB
        GEN["Bộ Script Giả lập<br/>(Initial Seed 30M & Delta Change)"]
        SRC[("DB Nguồn (Schema: vss)<br/>- vss_ho_gd_nhankhau (6 Partitions)<br/>- 3 Bảng Danh mục (Quốc tịch, Dân tộc, ĐBHC)")]
        GEN --> SRC
    end

    subgraph S2["CHẶNG 2: ĐỒNG BỘ VỀ VÙNG MIRROR"]
        direction TB
        BATCH["Luồng 2A: Batch Full Load<br/>(Nạp toàn bộ lần đầu)"]
        CDC["Luồng 2B: Real-time CDC<br/>(Debezium Source -> Kafka -> JDBC Sink)"]
        MIR[("Vùng Mirror (Schema: mirror)<br/>- mirror.vss_ho_gd_nhankhau (Bảng phẳng)<br/>- Unique Index: (ma_cd, ma_ho_gd)")]
        BATCH --> MIR
        CDC --> MIR
    end

    subgraph S3["CHẶNG 3: CHUẨN HÓA CUSTOMER 360"]
        direction TB
        MAP["Tiền xử lý Bảng Map<br/>Địa bàn hành chính 2025<br/>(Tỉnh & Xã)"]
        ENG["Engine Chuẩn hóa Kép<br/>- Full Load toàn bảng<br/>- Near Real-time (1 phút/lần qua Queue)"]
        C360[("Bảng Đích Chuẩn hóa (Schema: c360)<br/>c360.c360_thong_tin_ca_nhan<br/>(1 dòng duy nhất / 1 công dân + DQ_FLAGS)")]
        MAP --> ENG
        ENG --> C360
    end

    subgraph S4["CHẶNG 4: KHAI THÁC & ĐẦU RA"]
        direction TB
        RECON["1. Job Đối soát 3 Tầng<br/>(Nguồn <-> Mirror <-> C360)"]
        BI["2. Dashboard BI<br/>(Nhân khẩu, Chất lượng DQ, Giám sát Sync)"]
        API["3. Dịch vụ REST API<br/>(4 API Tra cứu + X-API-Key + Audit Log)"]
    end

    S1 ==> S2
    S2 ==> S3
    S3 ==> S4
```

---

## 2. Sơ đồ Phân bổ Hạ tầng Vật lý (Deployment Architecture)

Với quy mô **30 triệu công dân (~31,5 triệu dòng)** đã chia Partition, mỗi tầng dữ liệu chỉ chiếm **~10 GB**, giúp toàn bộ hệ thống chạy gọn nhẹ trên máy ảo Azure (hiện còn trống **106 GB / 123 GB**):

```mermaid
flowchart TB
    subgraph PC["MÁY TÍNH CÁ NHÂN (Local Workspace: streaming_pipeline)"]
        CODE["Mã nguồn điều khiển:<br/>- Scripts Full Load & Delta Generator<br/>- Cấu hình Kafka / Debezium Connectors<br/>- SQL Chuẩn hóa & Đối soát"]
        APP["Ứng dụng Khai thác:<br/>- FastAPI Server (REST API C360)<br/>- Công cụ BI (Metabase / Superset / DBeaver)"]
    end

    subgraph VM["MÁY ẢO AZURE (20.2.252.69 | 2 vCPU - 8GB RAM - 123GB SSD)"]
        subgraph PG["Container PostgreSQL 16 (Port 5432 | wal_level = logical)"]
            V_VSS[("Schema: vss<br/>(DB Nguồn - 10.4 GB)<br/>6 Partitions theo MA_TINH")]
            V_MIR[("Schema: mirror<br/>(Vùng Staging/Mirror - ~10 GB)<br/>Bảng phẳng + Trigger Queue")]
            V_C360[("Schema: c360<br/>(Vùng Chuẩn hóa - ~9 GB)<br/>Bảng C360 + Map + Queue + Mart")]
        end

        subgraph STREAM["Cụm Streaming CDC (Docker)"]
            DBZ["Debezium Connect 2.7<br/>(Port 8083)<br/>Source & Sink Connectors"]
            KFK[["Apache Kafka 3.9 KRaft<br/>(Port 9092 / 9094)"]]
            KUI["Kafka-UI<br/>(Port 8080)"]
        end

        V_VSS -.->|"1. Đọc WAL (pgoutput)"| DBZ
        DBZ <-->|"2. Đẩy/Đọc sự kiện CDC"| KFK
        DBZ -.->|"3. Upsert / Delete"| V_MIR
        V_VSS ==>|"Batch Full Load"| V_MIR
        V_MIR ==>|"Trigger Queue + Procedure (1 phút)"| V_C360
        KFK --- KUI
    end

    CODE -->|"Triển khai & Điều khiển (SSH / REST / JDBC)"| VM
    APP <-->|"Truy vấn dữ liệu C360 & Mart"| V_C360
```

---

## 3. Tóm tắt Nhiệm vụ của Từng Chặng

| Chặng | Đầu vào | Xử lý chính | Đầu ra | Trạng thái hiện tại |
| :--- | :--- | :--- | :--- | :--- |
| **Chặng 1: DB Nguồn** | Script sinh dữ liệu & 3 file CSV danh mục thật | Tạo bảng `vss_ho_gd_nhankhau` chia 6 Partitions theo `ma_tinh`; nạp 30M công dân (31,5M dòng) kèm các tỷ lệ lỗi chủ đích; nạp 3 bảng danh mục. | Schema `vss` (10,4 GB) + Publication `dbz_nhankhau_pub` | **ĐÃ HOÀN THÀNH** |
| **Chặng 2: Đồng bộ Mirror** | Schema `vss` + WAL Log | **1. Batch Full Load:** Copy toàn bộ bảng nguồn sang `mirror` (không bật Index khi nạp, nạp xong mới tạo Unique Index `(ma_cd, ma_ho_gd)`).<br/>**2. Real-time CDC:** Bật Debezium Source (`snapshot.mode=no_data`) $\rightarrow$ Kafka $\rightarrow$ JDBC Sink (`upsert`/`delete`). | Schema `mirror` luôn đồng bộ thời gian thực với `vss` | **Sẵn sàng triển khai** |
| **Chặng 3: Chuẩn hóa C360** | Schema `mirror` | **1. Bảng Map ĐBHC 2025:** Tách chuỗi `ma_dbhc_sn` thành bảng phẳng (`HIEN_HANH`, `SAP_NHAP`, `MO_HO`).<br/>**2. Chuẩn hóa:** Lọc nghiệp vụ (`TYPEID`, `TRANG_THAI_DUYET`), khử trùng theo `ma_cd` lấy `modify_date` mới nhất, làm sạch trường, gắn cờ `dq_flags`.<br/>**3. Cập nhật Kép:** Hỗ trợ cả Full Load và Near Real-time 1 phút/lần qua Trigger + Queue. | Bảng `c360.c360_thong_tin_ca_nhan` (mỗi `ma_cd` 1 dòng duy nhất) | Chờ triển khai sau Chặng 2 |
| **Chặng 4: Khai thác** | Schema `vss`, `mirror`, `c360` | **1. Đối soát:** Kiểm tra khớp số liệu 3 tầng.<br/>**2. BI Dashboard:** 3 nhóm biểu đồ (Nhân khẩu, Chất lượng dữ liệu, Sync Monitor).<br/>**3. REST API:** 4 API tra cứu + `X-API-Key` SHA-256 + Async Audit Log. | Báo cáo đối soát, BI Dashboard & REST API Service | Chờ triển khai sau Chặng 3 |

---

## 4. Lộ trình Xây dựng Tiếp theo (Step-by-Step)

Hiện tại **Chặng 1 (DB Nguồn 30M công dân có Partition)** đã hoàn tất 100% trên máy ảo Azure (ổ đĩa mới dùng **18 GB / 123 GB**, còn trống **106 GB**).

Chúng ta sẽ đi tiếp lần lượt từng bước:
1. **Bước tiếp theo (Chặng 2):**
   * Tạo các bảng ở `schema mirror`.
   * Tạo Kafka Topic & đăng ký **Debezium Source Connector** (`snapshot.mode = no_data`).
   * Chạy **Job Full Load** từ `vss` sang `mirror` và tạo Unique Index `(ma_cd, ma_ho_gd)`.
   * Đăng ký **Debezium JDBC Sink Connector** và chạy thử kịch bản biến động để xem dữ liệu chảy qua Kafka-UI sang bảng Mirror.
2. **Sau khi Chặng 2 thông suốt:** Chuyển sang xây dựng **Chặng 3 (Bảng Map ĐBHC 2025 + Engine Chuẩn hóa C360 + Trigger/Queue Near Real-time)**.
3. **Cuối cùng:** Xây dựng **Chặng 4 (Job Đối soát + BI Dashboard + 4 REST API)**.

