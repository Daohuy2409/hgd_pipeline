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
cur.execute("SELECT pid, now() - query_start AS dur, state, wait_event_type, wait_event, substring(query, 1, 80) FROM pg_stat_activity WHERE state != 'idle' AND pid != pg_backend_pid();")
for r in cur.fetchall():
    print(r)
cur.close()
conn.close()

