# ============================================================
# DATABRICKS NOTEBOOK - Real-time Analytics từ GCS
# Dùng gcsfs + OAuth Refresh Token (không bao giờ hết hạn)
# Tương thích Serverless & Classic cluster
#
# HƯỚNG DẪN SỬ DỤNG:
#   Chia file này thành 2 cell trong Databricks Notebook:
#   - Cell 1: Dòng %pip install (bỏ comment, chạy 1 lần duy nhất)
#   - Cell 2: Toàn bộ phần còn lại
# ============================================================

# Bước 1: Cài thư viện (bỏ dấu # ở dòng dưới, chạy 1 lần, rồi comment lại)
# %pip install gcsfs google-auth pandas pyarrow

# ============================================================
# CẤU HÌNH XÁC THỰC - ĐIỀN THÔNG TIN CỦA BẠN VÀO ĐÂY
# Lấy từ file: C:\Users\<tên>\AppData\Roaming\gcloud\application_default_credentials.json
# ============================================================
GCS_CLIENT_ID     = ""   # Giá trị "client_id" trong file ADC
GCS_CLIENT_SECRET = ""   # Giá trị "client_secret" trong file ADC
GCS_REFRESH_TOKEN = ""   # Giá trị "refresh_token" trong file ADC
GCS_BUCKET        = ""   # Tên bucket GCS của bạn (VD: "22001635_hovaten_cloud")
# ============================================================

import time
import pandas as pd
import gcsfs
from google.oauth2.credentials import Credentials
from pyspark.sql.functions import col, window, sum as _sum, count

# Tạo credentials từ Refresh Token
credentials = Credentials(
    token=None,
    refresh_token=GCS_REFRESH_TOKEN,
    client_id=GCS_CLIENT_ID,
    client_secret=GCS_CLIENT_SECRET,
    token_uri="https://oauth2.googleapis.com/token"
)

# Kết nối GCS
fs = gcsfs.GCSFileSystem(token=credentials)

# Kiểm tra kết nối lần đầu
try:
    parquet_files = fs.glob(f"{GCS_BUCKET}/*.parquet")
    print(f"✅ Kết nối GCS thành công! Tìm thấy {len(parquet_files)} file parquet.")
except Exception as e:
    print(f"❌ Lỗi kết nối GCS: {e}")
    raise

# ============================================================
# AUTO-REFRESH: Tự động cập nhật biểu đồ mỗi 30 giây
# Nhấn "Stop" (nút vuông đỏ) để dừng vòng lặp.
# ============================================================
REFRESH_INTERVAL = 30  # giây

while True:
    # Đọc lại toàn bộ file mới nhất từ GCS
    parquet_files = fs.glob(f"{GCS_BUCKET}/*.parquet")

    all_dfs = []
    for file_path in parquet_files:
        with fs.open(file_path, "rb") as f:
            all_dfs.append(pd.read_parquet(f))

    bronze_pandas = pd.concat(all_dfs, ignore_index=True)
    bronze_df     = spark.createDataFrame(bronze_pandas)

    # Silver
    silver_df = (
        bronze_df
        .filter(col("amount") > 0)
        .withColumn("order_timestamp", col("timestamp").cast("timestamp"))
        .drop("timestamp")
        .dropna(subset=["order_id", "product_id", "order_timestamp"])
    )

    # Gold
    gold_df = (
        silver_df
        .groupBy(window(col("order_timestamp"), "1 minute"))
        .agg(_sum("amount").alias("total_revenue"), count("order_id").alias("total_orders"))
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("total_revenue"),
            col("total_orders")
        )
        .orderBy("window_start")
    )

    total_rev = silver_df.agg(_sum("amount")).collect()[0][0]
    print(f"🔄 [{pd.Timestamp.now().strftime('%H:%M:%S')}] "
          f"{len(parquet_files)} files | {silver_df.count()} đơn | ${total_rev:,.2f} USD")

    # Hiển thị biểu đồ Real-time
    # Sau khi chạy: bấm (+) → Visualization → Bar Chart
    #   X axis: window_start
    #   Y axis: total_revenue
    display(gold_df)
    time.sleep(REFRESH_INTERVAL)
