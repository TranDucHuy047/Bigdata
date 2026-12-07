import redis
import pyodbc

r = redis.Redis(host='localhost', port=6379, decode_responses=True)
realtime_counts = r.hgetall("realtime_product_abandon_count")

conn_str = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=localhost,14333;"
    "DATABASE=ClickstreamDB;"
    "UID=sa;"
    "PWD=BigData@2026Password;"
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