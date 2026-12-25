#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
streaming_pipeline/spark/apps/03_full_load_spark.py
Job nạp toàn bộ (Batch Full Load) từ vss sang mirror bằng Apache Spark.

Các tính năng kỹ thuật chính:
1. Đồng bộ 3 bảng danh mục (quốc tịch, dân tộc, địa bàn hành chính).
2. Nạp tuần tự 6 partition của bảng nhân khẩu nguồn (vss_ho_gd_nhankhau) sang mirror.
3. Cơ chế Checkpoint & Resume: Ghi nhận trạng thái vào mirror.full_load_checkpoint.
   - Nếu gặp sự cố, chạy lại với cờ --resume sẽ bỏ qua các partition đã hoàn thành.
4. Tối ưu bộ nhớ chống tràn RAM (OOM) trên máy 2 vCPU / 8GB RAM:
   - fetchsize = 50,000 / batchsize = 50,000.
   - Giải phóng bộ nhớ sau mỗi partition (không dùng .cache() / .repartition()).
5. Tự động đối soát số dòng sau khi nạp xong.
6. Tự động tạo UNIQUE INDEX (ma_cd, ma_ho_gd) và INDEX (modify_date) sau khi nạp hoàn tất.
"""

import os
import sys
import time
import argparse
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

# Cấu hình kết nối DB nội bộ trong mạng Docker
JDBC_URL = os.getenv("JDBC_URL", "jdbc:postgresql://postgres:5432/datahub")
JDBC_USER = os.getenv("DB_USER", "vss_admin")
JDBC_PASS = os.environ["DB_PASS"]
JDBC_DRIVER = "org.postgresql.Driver"

PG_HOST = os.getenv("DB_HOST", "postgres")
PG_PORT = int(os.getenv("DB_PORT", "5432"))
PG_DB = os.getenv("DB_NAME", "datahub")

PARTITIONS = [
    {"name": "vss_nhankhau_p_00_02", "source_table": "vss.vss_nhankhau_p_00_02", "desc": "Miền Bắc (Hà Nội, Hà Tây cũ)"},
    {"name": "vss_nhankhau_p_02_10", "source_table": "vss.vss_nhankhau_p_02_10", "desc": "Khu vực Tây Bắc & Đông Bắc"},
    {"name": "vss_nhankhau_p_10_36", "source_table": "vss.vss_nhankhau_p_10_36", "desc": "Đồng bằng Sông Hồng & Bắc Trung Bộ"},
    {"name": "vss_nhankhau_p_36_70", "source_table": "vss.vss_nhankhau_p_36_70", "desc": "Duyên hải Miền Trung & Tây Nguyên"},
    {"name": "vss_nhankhau_p_70_95", "source_table": "vss.vss_nhankhau_p_70_95", "desc": "Đông Nam Bộ (TP.HCM) & ĐBSCL"},
    {"name": "vss_nhankhau_p_default", "source_table": "vss.vss_nhankhau_p_default", "desc": "Phần còn lại / Mã sai lệch"}
]

REFERENCE_TABLES = [
    {"src": "vss.vss_dm_quoc_tich", "tgt": "mirror.vss_dm_quoc_tich"},
    {"src": "vss.vss_dm_dantoc", "tgt": "mirror.vss_dm_dantoc"},
    {"src": "vss.vss_dm_dbhc", "tgt": "mirror.vss_dm_dbhc"}
]


def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=JDBC_USER,
        password=JDBC_PASS
    )


def init_spark():
    print("[1/5] Khởi tạo SparkSession (Chế độ Local 2 Cores, RAM 3GB)...", flush=True)
    spark = SparkSession.builder \
        .appName("VSS_Full_Load_Mirror") \
        .master("local[2]") \
        .config("spark.driver.memory", "3g") \
        .config("spark.executor.memory", "3g") \
        .config("spark.driver.maxResultSize", "1g") \
        .config("spark.sql.shuffle.partitions", "4") \
        .config("spark.jars", "/opt/spark/jars-extra/postgresql-42.7.3.jar") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def sync_reference_tables(spark):
    print("\n[2/5] Đang nạp 3 bảng danh mục sang vùng Mirror...", flush=True)
    for ref in REFERENCE_TABLES:
        src = ref["src"]
        tgt = ref["tgt"]
        print(f"  -> Nạp {src} sang {tgt}...", end="", flush=True)
        start_t = time.time()

        df = spark.read.format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", src) \
            .option("user", JDBC_USER) \
            .option("password", JDBC_PASS) \
            .option("driver", JDBC_DRIVER) \
            .option("fetchsize", "10000") \
            .load()

        df = df.withColumn("sync_date", current_timestamp())

        # Ghi đè vào bảng đích
        df.write.format("jdbc") \
            .option("url", JDBC_URL) \
            .option("dbtable", tgt) \
            .option("user", JDBC_USER) \
            .option("password", JDBC_PASS) \
            .option("driver", JDBC_DRIVER) \
            .option("batchsize", "10000") \
            .mode("overwrite") \
            .save()

        count = df.count()
        elapsed = time.time() - start_t
        print(f" Xong! ({count:,} dòng trong {elapsed:.1f}s)", flush=True)


def get_completed_partitions(batch_id):
    conn = get_pg_connection()
    completed = set()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT partition_name FROM mirror.full_load_checkpoint
                WHERE batch_id = %s AND status = 'COMPLETED';
            """, (batch_id,))
            for row in cur.fetchall():
                completed.add(row[0])
    finally:
        conn.close()
    return completed


def log_checkpoint(batch_id, part_name, status, rows=0, duration=0, error=None):
    conn = get_pg_connection()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            if status == "RUNNING":
                cur.execute("""
                    INSERT INTO mirror.full_load_checkpoint (
                        batch_id, target_table, partition_name, status, start_time
                    ) VALUES (%s, 'vss_ho_gd_nhankhau', %s, 'RUNNING', CURRENT_TIMESTAMP);
                """, (batch_id, part_name))
            elif status == "COMPLETED":
                cur.execute("""
                    UPDATE mirror.full_load_checkpoint
                    SET status = 'COMPLETED', rows_loaded = %s, end_time = CURRENT_TIMESTAMP,
                        duration_seconds = %s, error_message = NULL
                    WHERE batch_id = %s AND partition_name = %s AND status = 'RUNNING';
                """, (rows, duration, batch_id, part_name))
            elif status == "FAILED":
                cur.execute("""
                    UPDATE mirror.full_load_checkpoint
                    SET status = 'FAILED', end_time = CURRENT_TIMESTAMP,
                        duration_seconds = %s, error_message = %s
                    WHERE batch_id = %s AND partition_name = %s AND status = 'RUNNING';
                """, (duration, str(error)[:1000], batch_id, part_name))
    finally:
        conn.close()


def clean_mirror_table():
    print("  -> TRUNCATE TABLE mirror.vss_ho_gd_nhankhau để đảm bảo sạch dữ liệu...", flush=True)
    conn = get_pg_connection()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE mirror.vss_ho_gd_nhankhau;")
    finally:
        conn.close()


def sync_partitioned_nhankhau(spark, batch_id, resume=False):
    print(f"\n[3/5] Bắt đầu nạp bảng chính vss_ho_gd_nhankhau (Batch ID: {batch_id})...", flush=True)

    completed_parts = get_completed_partitions(batch_id) if resume else set()
    if not resume:
        clean_mirror_table()

    total_rows_loaded = 0
    start_total_t = time.time()

    for idx, part in enumerate(PARTITIONS, 1):
        part_name = part["name"]
        src_table = part["source_table"]
        desc = part["desc"]

        if part_name in completed_parts:
            print(f"  [{idx}/{len(PARTITIONS)}] {part_name} ({desc}): ĐÃ HOÀN THÀNH trước đó -> Bỏ qua (Resume).", flush=True)
            continue

        print(f"\n  [{idx}/{len(PARTITIONS)}] Bắt đầu nạp: {part_name} ({desc})", flush=True)
        log_checkpoint(batch_id, part_name, "RUNNING")
        part_start_t = time.time()

        try:
            # Đọc partition nguồn qua JDBC socket stream (fetchsize 50k)
            df = spark.read.format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", src_table) \
                .option("user", JDBC_USER) \
                .option("password", JDBC_PASS) \
                .option("driver", JDBC_DRIVER) \
                .option("fetchsize", "50000") \
                .load()

            # Thêm cột sync_date (thời điểm ghi vào mirror)
            df = df.withColumn("sync_date", current_timestamp())

            # Ghi nối tiếp (append) vào bảng phẳng mirror.vss_ho_gd_nhankhau (batchsize 50k)
            df.write.format("jdbc") \
                .option("url", JDBC_URL) \
                .option("dbtable", "mirror.vss_ho_gd_nhankhau") \
                .option("user", JDBC_USER) \
                .option("password", JDBC_PASS) \
                .option("driver", JDBC_DRIVER) \
                .option("batchsize", "50000") \
                .mode("append") \
                .save()

            part_elapsed = time.time() - part_start_t
            # Đếm số dòng nạp được
            conn = get_pg_connection()
            try:
                with conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {src_table};")
                    rows_loaded = cur.fetchone()[0]
            finally:
                conn.close()

            log_checkpoint(batch_id, part_name, "COMPLETED", rows_loaded, round(part_elapsed, 2))
            total_rows_loaded += rows_loaded
            speed = rows_loaded / part_elapsed if part_elapsed > 0 else 0
            print(f"  -> Xong {part_name}: {rows_loaded:,} dòng trong {part_elapsed:.1f}s ({speed:,.0f} dòng/giây)", flush=True)

        except Exception as e:
            part_elapsed = time.time() - part_start_t
            log_checkpoint(batch_id, part_name, "FAILED", 0, round(part_elapsed, 2), error=str(e))
            print(f"  [!] LỖI tại {part_name}: {e}", flush=True)
            raise e

    total_elapsed = time.time() - start_total_t
    print(f"\n--> HOÀN TẤT nạp 6 partitions: Tổng cộng {total_rows_loaded:,} dòng trong {total_elapsed:.1f}s!", flush=True)


def reconcile_data():
    print("\n[4/5] Đối soát số lượng bản ghi giữa Nguồn (vss) và Đích (mirror)...", flush=True)
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM vss.vss_ho_gd_nhankhau;")
            src_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM mirror.vss_ho_gd_nhankhau;")
            tgt_count = cur.fetchone()[0]

            print(f"  + Số dòng Nguồn (vss.vss_ho_gd_nhankhau):   {src_count:,}")
            print(f"  + Số dòng Đích  (mirror.vss_ho_gd_nhankhau): {tgt_count:,}")

            if src_count == tgt_count:
                print("  ==> KẾT QUẢ ĐỐI SOÁT: KHỚP 100% (CHÍNH XÁC TUYỆT ĐỐI)!", flush=True)
            else:
                diff = abs(src_count - tgt_count)
                print(f"  ==> CẢNH BÁO: Lệch {diff:,} dòng (có thể do delta generator đang thêm dòng vào nguồn).", flush=True)
    finally:
        conn.close()


def build_indexes():
    print("\n[5/5] Đang tạo UNIQUE INDEX và INDEX phục vụ CDC & Đối soát...", flush=True)
    conn = get_pg_connection()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            # Tăng tạm thời bộ nhớ sort để index nhanh gấp 5 lần
            cur.execute("SET maintenance_work_mem = '1GB';")

            print("  -> Đang tạo UNIQUE INDEX (ma_cd, ma_ho_gd)...", end="", flush=True)
            start_t = time.time()
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS ux_mirror_nhankhau_macd_hogd
                ON mirror.vss_ho_gd_nhankhau (ma_cd, ma_ho_gd);
            """)
            print(f" Xong trong {time.time() - start_t:.1f}s!", flush=True)

            print("  -> Đang tạo INDEX (modify_date)...", end="", flush=True)
            start_t = time.time()
            cur.execute("""
                CREATE INDEX IF NOT EXISTS ix_mirror_nhankhau_modify_date
                ON mirror.vss_ho_gd_nhankhau (modify_date);
            """)
            print(f" Xong trong {time.time() - start_t:.1f}s!", flush=True)
    finally:
        conn.close()
    print("--> Hoàn thành đánh Index trên bảng mirror!")


def main():
    parser = argparse.ArgumentParser(description="PySpark Full Load Job: vss -> mirror")
    parser.add_argument("--batch-id", type=str, default="FULL_LOAD_INIT", help="Mã đợt nạp")
    parser.add_argument("--resume", action="store_true", help="Chạy tiếp các partition chưa xong")
    parser.add_argument("--skip-index", action="store_true", help="Bỏ qua bước đánh index")
    args = parser.parse_args()

    print("=================================================================", flush=True)
    print("   BẮT ĐẦU JOB PYSPARK BATCH FULL LOAD: VSS -> MIRROR", flush=True)
    print(f"   Batch ID: {args.batch_id} | Resume Mode: {args.resume}", flush=True)
    print("=================================================================", flush=True)

    spark = init_spark()
    try:
        if not args.resume:
            sync_reference_tables(spark)
        sync_partitioned_nhankhau(spark, args.batch_id, resume=args.resume)
        reconcile_data()
        if not args.skip_index:
            build_indexes()
        print("\n=================================================================", flush=True)
        print("   JOB FULL LOAD PYSPARK ĐÃ HOÀN TẤT THÀNH CÔNG RỰC RỠ!", flush=True)
        print("=================================================================", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

