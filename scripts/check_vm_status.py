import os
import psycopg2

conn = psycopg2.connect(
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", "5432")),
    user=os.getenv("DB_USER", "vss_admin"),
    password=os.environ["DB_PASS"],
    dbname=os.getenv("DB_NAME", "datahub"),
)
cur = conn.cursor()
cur.execute("""
    SELECT c.relname, l.mode, l.granted 
    FROM pg_locks l 
    JOIN pg_class c ON l.relation = c.oid 
    WHERE l.pid = 14129 AND c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'c360')
    ORDER BY c.relname;
""")
rows = cur.fetchall()
print(f"Locks held by PID 14129 ({len(rows)}):")
for r in rows:
    print(f"  Table: {r[0]} | Mode: {r[1]} | Granted: {r[2]}")
conn.close()
