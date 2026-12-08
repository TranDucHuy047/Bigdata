import os
import redis
import pyodbc


def _load_env():
    env_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")
    if not os.path.exists(env_path):
        return
    with open(env_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v


_load_env()

r = redis.Redis(
    host=os.environ.get("REDIS_HOST", "localhost"),
    port=int(os.environ.get("REDIS_PORT", "6379")),
    password=os.environ.get("REDIS_PASSWORD") or None,
    decode_responses=True,
)
realtime_counts = r.hgetall("realtime_product_abandon_count")

mssql_host = os.environ.get("MSSQL_HOST", "localhost")
mssql_port = os.environ.get("MSSQL_PORT", "14333")
mssql_db = os.environ.get("MSSQL_DB", "ClickstreamDB")
mssql_user = os.environ.get("MSSQL_USER", "sa")
mssql_pwd = os.environ.get("MSSQL_SA_PASSWORD", "")

conn_str = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    f"SERVER={mssql_host},{mssql_port};"
    f"DATABASE={mssql_db};"
    f"UID={mssql_user};"
    f"PWD={mssql_pwd};"
    "TrustServerCertificate=yes;"
)

print("=== BẢNG ĐỐI CHIẾU TÍNH NHẤT QUÁN (REDIS REAL-TIME vs SQL SERVER BATCH) ===")
print(f"{'Mã SP':<12} | {'Real-time (Redis)':<20} | {'Batch (SQL Server)':<20} | {'Tỷ lệ bỏ giỏ (%)'}")
print("-" * 75)

try:
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()
    cursor.execute("SELECT product_id, abandoned_count, abandonment_rate_pct FROM ProductAbandonmentStats")
    rows = cursor.fetchall()

    for row in rows:
        prod_id = row.product_id
        batch_val = row.abandoned_count
        rate_pct = row.abandonment_rate_pct
        rt_val = int(realtime_counts.get(prod_id, 0))
        print(f"{prod_id:<12} | {rt_val:<20} | {batch_val:<20} | {rate_pct}%")
except Exception as e:
    print("Lưu ý: Hãy chạy spark_batch_job.py trước hoặc kiểm tra ODBC Driver:", e)