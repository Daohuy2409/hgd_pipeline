import os
import psycopg2
import time

conn = psycopg2.connect(
    host=os.getenv('DB_HOST', 'localhost'),
    port=int(os.getenv('DB_PORT', '5432')),
    user=os.getenv('DB_USER', 'vss_admin'),
    password=os.environ['DB_PASS'],
    dbname=os.getenv('DB_NAME', 'datahub'),
)
conn.autocommit = True
cur = conn.cursor()

print("1. Pushing out-of-sync snapshot keys into c360_change_queue...")
t0 = time.time()
cur.execute("""
    INSERT INTO c360.c360_change_queue (ma_cd, thao_tac)
    SELECT DISTINCT m.ma_cd, 'U'
    FROM mirror.vss_ho_gd_nhankhau m
    JOIN c360.thong_tin_ca_nhan c ON m.ma_cd = c.ma_cd
    WHERE (m.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR m.typeid IS NULL)
      AND (m.trang_thai_duyet IN (0, 2) OR m.trang_thai_duyet IS NULL)
      AND m.modify_date > c.modify_date_moi_nhat;
""")
print(f"Pushed out-of-sync keys in {time.time() - t0:.2f}s")

print("2. Pushing orphan keys into c360_change_queue...")
t0 = time.time()
cur.execute("""
    INSERT INTO c360.c360_change_queue (ma_cd, thao_tac)
    SELECT c.ma_cd, 'D'
    FROM c360.thong_tin_ca_nhan c
    WHERE NOT EXISTS (
        SELECT 1 FROM mirror.vss_ho_gd_nhankhau m
        WHERE m.ma_cd = c.ma_cd 
          AND (m.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR m.typeid IS NULL)
          AND (m.trang_thai_duyet IN (0, 2) OR m.trang_thai_duyet IS NULL)
    );
""")
print(f"Pushed orphan keys in {time.time() - t0:.2f}s")

cur.close()
conn.close()
print("Done. Near-realtime consumer will drain the queue automatically.")

