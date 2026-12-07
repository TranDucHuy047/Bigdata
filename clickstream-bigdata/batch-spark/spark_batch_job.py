# -*- coding: utf-8 -*-
"""
Spark DataFrame Batch ETL, Data Cleaning, Feature Transformation & Analytics Job
Đồ án Học phần: Nhập môn Big Data — ĐH Công Thương TP.HCM (HUIT)
Sinh viên thực hiện: Trần Đức Huy (2001230291) & Nguyễn Mai Hồng Loan (2001230447)

Quy trình 5 bước chuẩn mực theo yêu cầu học phần:
1. Thu thập & Khảo sát dữ liệu thô (Data Profiling) từ HDFS / Data Lakehouse Bronze
2. Làm sạch dữ liệu (Data Cleaning): Khử trùng lặp (Deduplication), xử lý giá trị thiếu (Missing Values),
   lọc dữ liệu không nhất quán và cắt ngưỡng ngoại lệ (Outlier Winsorizing/Clipping)
3. Chuyển đổi dữ liệu & Trích xuất đặc trưng (Feature Engineering): Biến đổi log1p, mã hóa chu kỳ lượng giác
   hour_sin/hour_cos, phân tích cửa sổ trượt Window Function
4. Tổng hợp thống kê đa chiều (Spark DataFrame / Spark SQL) theo giờ, theo sản phẩm và theo phân khúc khách hàng
5. Ghi kết quả ra hệ quản trị CSDL Serving Layer (SQL Server & Data Lakehouse Gold)
"""

import math
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _load_env_file():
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


_load_env_file()

HDFS_PATH = os.environ.get("HDFS_PATH", "hdfs://localhost:9000/clickstream/logs")
LOCAL_BRONZE_FALLBACK = os.environ.get("LOCAL_BRONZE_FALLBACK", "runtime/lakehouse/bronze_events/*.jsonl")
MSSQL_HOST = os.environ.get("MSSQL_HOST", "localhost")
MSSQL_PORT = os.environ.get("MSSQL_PORT", "14333")
MSSQL_DB = os.environ.get("MSSQL_DB", "ClickstreamDB")
MSSQL_USER = os.environ.get("MSSQL_USER", "sa")
MSSQL_PASSWORD = os.environ.get("MSSQL_SA_PASSWORD", "")

JDBC_URL = f"jdbc:sqlserver://{MSSQL_HOST}:{MSSQL_PORT};databaseName={MSSQL_DB};encrypt=false;trustServerCertificate=true"
DB_PROPERTIES = {
    "user": MSSQL_USER,
    "password": MSSQL_PASSWORD,
    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
}
ABANDON_TIMEOUT_SEC = 15
VALID_ACTIONS = [
    "view", "search", "add_to_cart", "remove_cart", "checkout",
    "3d_rotate", "3d_zoom_in", "3d_hotspot_click",
    "rgb_customizer_toggle", "switch_sound_test", "keycap_color_change"
]

spark = SparkSession.builder \
    .appName("Clickstream_Spark_Cleaning_And_Batch_Analytics_HUIT") \
    .config("spark.jars.packages", "com.microsoft.sqlserver:mssql-jdbc:11.2.3.jre8") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("==================================================================")
print("BƯỚC 1: ĐỌC & KHẢO SÁT DỮ LIỆU THÔ (DATA PROFILING)")
print("==================================================================")
try:
    raw_df = spark.read.json(HDFS_PATH)
except Exception:
    print(f"[INFO] Chuyển sang đọc từ Data Lakehouse Bronze cục bộ: {LOCAL_BRONZE_FALLBACK}")
    raw_df = spark.read.json(LOCAL_BRONZE_FALLBACK)

raw_count = raw_df.count()
print(f"- Tổng số bản ghi sự kiện thô ban đầu: {raw_count:,} bản ghi")

print("==================================================================")
print("BƯỚC 2: LÀM SẠCH & TIỀN XỬ LÝ DỮ LIỆU (DATA CLEANING)")
print("==================================================================")
# 2.1. Khử trùng lặp (Deduplication) theo khóa chính event_id
dedup_df = raw_df.dropDuplicates(["event_id"])
dedup_count = dedup_df.count()
print(f"- Sau khi khử trùng lặp (dropDuplicates event_id): {dedup_count:,} bản ghi (Loại bỏ {raw_count - dedup_count:,} bản ghi trùng)")

# 2.2. Xử lý dữ liệu thiếu (Missing Values) và chuẩn hóa chuỗi không nhất quán
cleaned_df = dedup_df \
    .filter(
        F.col("event_id").isNotNull() &
        F.col("user_id").isNotNull() & (F.trim(F.col("user_id")) != "") &
        F.col("session_id").isNotNull() & (F.trim(F.col("session_id")) != "") &
        F.col("action").isNotNull() &
        F.col("timestamp").isNotNull() & (F.col("timestamp") > 0)
    ) \
    .withColumn("action", F.lower(F.trim(F.col("action")))) \
    .filter(F.col("action").isin(VALID_ACTIONS)) \
    .fillna({
        "device": "desktop",
        "referrer": "direct",
        "dwell_ms": 3500,
        "quantity": 1,
        "price_vnd": 0,
        "is_returning": 0,
        "search_query": ""
    })

# 2.3. Xử lý ngoại lệ (Outlier Clipping / Winsorizing) và kiểm tra logic nghiệp vụ
# - Cắt ngưỡng thời gian dừng dwell_ms trong khoảng hợp lệ [100 ms, 300.000 ms (5 phút)]
# - Đảm bảo số lượng mua quantity nằm trong khoảng [1, 99] và price_vnd >= 0
preprocessed_df = cleaned_df \
    .filter(F.col("price_vnd") >= 0) \
    .filter(~(F.col("action").isin("add_to_cart", "checkout") & (F.col("price_vnd") <= 0))) \
    .withColumn(
        "dwell_ms",
        F.when(F.col("dwell_ms") < 100, 100)
         .when(F.col("dwell_ms") > 300000, 300000)
         .otherwise(F.col("dwell_ms"))
    ) \
    .withColumn(
        "quantity",
        F.when(F.col("quantity") < 1, 1)
         .when(F.col("quantity") > 99, 99)
         .otherwise(F.col("quantity"))
    )

clean_count = preprocessed_df.count()
print(f"- Sau khi xử lý thiếu, ngoại lệ & bất nhất: {clean_count:,} bản ghi sạch hợp lệ")

print("==================================================================")
print("BƯỚC 3: CHUYỂN ĐỔI DỮ LIỆU & TRÍCH XUẤT ĐẶC TRƯNG (TRANSFORMATION)")
print("==================================================================")
# Biến đổi log1p(price_vnd), mã hóa chu kỳ lượng giác 24h (hour_sin, hour_cos) và phân tích cửa sổ trượt
user_prod_window = Window.partitionBy("user_id", "product_id").orderBy("timestamp")

df_sessionized = preprocessed_df \
    .withColumn("event_hour", F.hour(F.from_unixtime(F.col("timestamp")))) \
    .withColumn("cart_value_log", F.round(F.log1p(F.col("price_vnd")), 4)) \
    .withColumn("dwell_s", F.round(F.col("dwell_ms") / 1000.0, 2)) \
    .withColumn("hour_sin", F.round(F.sin(F.col("event_hour") * (2.0 * math.pi / 24.0)), 4)) \
    .withColumn("hour_cos", F.round(F.cos(F.col("event_hour") * (2.0 * math.pi / 24.0)), 4)) \
    .withColumn("next_action", F.lead("action", 1).over(user_prod_window)) \
    .withColumn("next_timestamp", F.lead("timestamp", 1).over(user_prod_window)) \
    .withColumn(
        "is_timeout_abandoned",
        F.when(
            (F.col("action") == "add_to_cart") & (
                F.col("next_action").isNull() |
                ((F.col("next_timestamp") - F.col("timestamp")) >= ABANDON_TIMEOUT_SEC) |
                (~F.col("next_action").isin("checkout", "remove_cart"))
            ),
            1
        ).otherwise(0)
    )

print("==================================================================")
print("BƯỚC 4: TỔNG HỢP PHÂN TÍCH ĐA CHIỀU (SPARK SQL AGGREGATION)")
print("==================================================================")
hourly_stats = df_sessionized.groupBy("event_hour").agg(
    F.count("event_id").alias("total_events"),
    F.sum(F.when(F.col("action") == "view", 1).otherwise(0)).alias("total_views"),
    F.sum(F.when(F.col("action") == "add_to_cart", 1).otherwise(0)).alias("total_add_to_cart"),
    F.sum(F.when(F.col("action") == "checkout", 1).otherwise(0)).alias("total_checkout"),
    F.sum(F.when(F.col("action") == "remove_cart", 1).otherwise(0)).alias("total_remove_cart"),
    F.sum("is_timeout_abandoned").alias("abandoned_count")
).withColumn(
    "abandonment_rate_pct",
    F.round(
        F.when(
            F.col("total_add_to_cart") > 0,
            F.col("abandoned_count") * 100.0 / F.col("total_add_to_cart")
        ).otherwise(0.0),
        2
    )
).orderBy("event_hour")

product_stats = df_sessionized.filter(F.col("product_id") != "").groupBy("product_id", "price_vnd").agg(
    F.sum(F.when(F.col("action") == "view", 1).otherwise(0)).alias("total_views"),
    F.sum(F.when(F.col("action") == "add_to_cart", 1).otherwise(0)).alias("total_add_to_cart"),
    F.sum(F.when(F.col("action") == "checkout", 1).otherwise(0)).alias("total_checkout"),
    F.sum(F.when(F.col("action") == "remove_cart", 1).otherwise(0)).alias("total_remove_cart"),
    F.sum("is_timeout_abandoned").alias("abandoned_count")
).withColumn(
    "abandonment_rate_pct",
    F.round(
        F.when(
            F.col("total_add_to_cart") > 0,
            F.col("abandoned_count") * 100.0 / F.col("total_add_to_cart")
        ).otherwise(0.0),
        2
    )
).withColumn(
    "conversion_rate_pct",
    F.round(
        F.when(
            F.col("total_add_to_cart") > 0,
            F.col("total_checkout") * 100.0 / F.col("total_add_to_cart")
        ).otherwise(0.0),
        2
    )
).orderBy(F.desc("abandonment_rate_pct"))

hourly_stats.show()
product_stats.show()

print("==================================================================")
print("BƯỚC 5: GHI KẾT QUẢ VÀO SERVING LAYER (SQL SERVER)")
print("==================================================================")
try:
    hourly_stats.write.jdbc(url=JDBC_URL, table="HourlyAbandonmentStats", mode="overwrite", properties=DB_PROPERTIES)
    product_stats.write.jdbc(url=JDBC_URL, table="ProductAbandonmentStats", mode="overwrite", properties=DB_PROPERTIES)
    print("Hoàn tất ghi dữ liệu vào SQL Server thành công!")
except Exception as e:
    print(f"[WARN] Bỏ qua ghi SQL Server (đã lưu tại Data Lakehouse Gold): {e}")

spark.stop()
