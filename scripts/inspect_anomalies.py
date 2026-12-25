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

print("--- Checking wrong snapshot samples ---")
cur.execute('''
    SELECT m.ma_cd, m.modify_date, c.modify_date_moi_nhat, m.ma_ho_gd, c.ma_ho_gd_moi_nhat
    FROM mirror.vss_ho_gd_nhankhau m
    JOIN c360.thong_tin_ca_nhan c ON m.ma_cd = c.ma_cd
    WHERE (m.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR m.typeid IS NULL)
      AND (m.trang_thai_duyet IN (0, 2) OR m.trang_thai_duyet IS NULL)
      AND m.modify_date > c.modify_date_moi_nhat
    LIMIT 5;
''')
for r in cur.fetchall():
    print("Wrong snapshot:", r)

print("\n--- Checking orphan 0000680861 in mirror ---")
cur.execute('''
    SELECT ma_cd, ma_ho_gd, typeid, trang_thai_duyet, modify_date 
    FROM mirror.vss_ho_gd_nhankhau 
    WHERE ma_cd = '0000680861';
''')
print("Mirror records for 0000680861:", cur.fetchall())

print("\n--- Count of all out-of-sync keys ---")
cur.execute('''
    SELECT count(DISTINCT m.ma_cd)
    FROM mirror.vss_ho_gd_nhankhau m
    JOIN c360.thong_tin_ca_nhan c ON m.ma_cd = c.ma_cd
    WHERE (m.typeid NOT IN ('GT', 'GM', 'GG', 'GK') OR m.typeid IS NULL)
      AND (m.trang_thai_duyet IN (0, 2) OR m.trang_thai_duyet IS NULL)
      AND m.modify_date > c.modify_date_moi_nhat;
''')
print("Total out-of-sync keys in mirror > c360:", cur.fetchone())

cur.close()
conn.close()
