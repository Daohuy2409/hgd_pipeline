import os
import psycopg2

conn = psycopg2.connect(
    host=os.getenv('DB_HOST', 'localhost'),
    port=int(os.getenv('DB_PORT', '5432')),
    user=os.getenv('DB_USER', 'vss_admin'),
    password=os.environ['DB_PASS'],
    dbname=os.getenv('DB_NAME', 'datahub'),
)
cur = conn.cursor()
cur.execute("""
    SELECT c.ma_cd, c.ho_ten, c.modify_date_moi_nhat
    FROM c360.thong_tin_ca_nhan c
    WHERE NOT EXISTS (
        SELECT 1 FROM mirror.vss_ho_gd_nhankhau m
        WHERE m.ma_cd = c.ma_cd 
          AND (m.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR m.typeid IS NULL)
          AND (m.trang_thai_duyet IN (0, 2) OR m.trang_thai_duyet IS NULL)
    )
    LIMIT 5;
""")
print("Sample orphans:")
for r in cur.fetchall():
    print(r)

cur.close()
conn.close()
