# ============================================================
# DATABRICKS NOTEBOOK - Real-time Analytics từ GCS
# Dùng gcsfs + Python (tương thích Serverless & Classic)
# KHÔNG cần Hadoop config, KHÔNG cần Service Account Key
# ============================================================

# Bước 1: Cài thư viện (chạy ô này trước, mất ~30 giây)
# %pip install gcsfs google-auth pandas pyarrow

# ============================================================
# Bước 2: Xác thực và đọc dữ liệu từ GCS
# ============================================================

# --- CẤU HÌNH (không cần thay đổi) ---
GCS_CLIENT_ID     = ""
GCS_REFRESH_TOKEN = ""
GCS_BUCKET        = ""
# --------------------------------------

import gcsfs
import pandas as pd
from google.oauth2.credentials import Credentials
from pyspark.sql.functions import col, to_timestamp, window, sum as _sum, count

# Tạo credentials từ Refresh Token (không hết hạn)
credentials = Credentials(
    token=None,
    refresh_token=GCS_REFRESH_TOKEN,
    client_id=GCS_CLIENT_ID,
    client_secret=GCS_CLIENT_SECRET,
    token_uri="https://oauth2.googleapis.com/token"
)

# Kết nối GCS
fs = gcsfs.GCSFileSystem(token=credentials)

# Liệt kê file parquet trong bucket
parquet_files = fs.glob(f"{GCS_BUCKET}/*.parquet")
print(f"✅ Kết nối GCS thành công! Tìm thấy {len(parquet_files)} file parquet.")

# ============================================================
# BRONZE LAYER: Đọc tất cả file parquet từ GCS vào Pandas
# ============================================================
all_dfs = []
for file_path in parquet_files:
    with fs.open(file_path, "rb") as f:
        all_dfs.append(pd.read_parquet(f))

bronze_pandas = pd.concat(all_dfs, ignore_index=True)
print(f"📦 BRONZE: {len(bronze_pandas)} đơn hàng")

# Chuyển sang Spark DataFrame để dùng Medallion Architecture
bronze_df = spark.createDataFrame(bronze_pandas)

# ============================================================
# SILVER LAYER: Làm sạch dữ liệu
# ============================================================
silver_df = (
    bronze_df
    .filter(col("amount") > 0)
    .withColumn("order_timestamp", col("timestamp").cast("timestamp"))  # Tự nhận dạng mọi định dạng ISO
    .drop("timestamp")
    .dropna(subset=["order_id", "product_id", "order_timestamp"])
)
print(f"🥈 SILVER: {silver_df.count()} đơn hàng sau khi làm sạch")

# ============================================================
# GOLD LAYER: Tổng hợp doanh thu theo từng phút
# ============================================================
gold_df = (
    silver_df
    .groupBy(window(col("order_timestamp"), "1 minute"))
    .agg(
        _sum("amount").alias("total_revenue"),
        count("order_id").alias("total_orders")
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("total_revenue"),
        col("total_orders")
    )
    .orderBy("window_start")
)

total_rev = silver_df.agg(_sum("amount")).collect()[0][0]
print(f"🥇 GOLD: {gold_df.count()} khoảng thời gian")
print(f"💰 Tổng doanh thu: ${total_rev:,.2f} USD")

# ============================================================
# VISUALIZATION: Hiển thị biểu đồ bằng display() của Databricks
# Sau khi chạy: bấm (+) → Visualization → Bar Chart
#   X axis: window_start
#   Y axis: total_revenue
# ============================================================
display(gold_df)
