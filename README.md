# Đồ án Hệ thống Phân tích Dữ liệu Thương mại Điện tử Thời gian thực (Real-time Analytics)

Đây là tài liệu hướng dẫn cực kỳ chi tiết, được viết theo từng bước "cầm tay chỉ việc", đảm bảo ngay cả những bạn chưa bao giờ chạm vào Google Cloud (GCP) hay Docker cũng có thể tự chạy được thành công 100%.

---

## 🌻 Bức tranh toàn cảnh (Kiến trúc hệ thống)
Hệ thống này mô phỏng luồng dữ liệu y hệt các sàn thương mại điện tử thật (như Shopee, Lazada):
1. **Mock Data Generator:** Một chương trình giả làm hàng ngàn người dùng, liên tục "chốt đơn" (tự động tạo giao dịch ảo) mỗi giây.
2. **Order Service API:** Đóng vai trò là cửa hàng tiếp nhận đơn hàng ảo, đóng gói lại và chuyển cho Shipper.
3. **Apache Kafka (Broker):** Đóng vai trò là bưu điện/nhà kho siêu tốc, hứng tất cả đơn hàng đó vào hàng đợi.
4. **Ingestion Service:** Một nhân viên chăm chỉ liên tục chộp lấy các đơn hàng từ nhà kho Kafka, cứ gom đủ **10 đơn hàng** là đóng thành 1 thùng hàng tên là `.parquet` và ném lên Google Cloud Storage.
5. **Databricks:** Nơi tiếp nhận các thùng hàng `.parquet` từ Google Cloud, mở thùng ra tính toán và vẽ biểu đồ Doanh thu theo từng phút.

---

## 🛠️ Cần chuẩn bị gì trước khi chạy?
1. Máy tính phải cài phần mềm **Docker Desktop** (và đã mở nó lên, thấy hiện icon màu xanh lá là chạy).
2. Tài khoản Google Cloud Platform (Đã add thẻ Visa và nhận gói free trial).
3. Cài đặt sẵn phần mềm **Google Cloud CLI (gcloud)** trên máy tính Windows.

---

## 🚀 Hướng Dẫn Chạy Từng Bước (Bắt Buộc Làm Đúng Thứ Tự)

### BƯỚC 1: Lên Mạng Tạo Thùng Chứa (GCS Bucket)
1. Mở trang Web [Google Cloud Console](https://console.cloud.google.com/).
2. Trên thanh tìm kiếm, gõ **Cloud Storage** và chọn **Buckets**.
3. Bấm nút **CREATE (Tạo mới)**.
4. Ở mục *Name your bucket*: Nhập vào một cái tên **viết thường, không dấu, không cách, và không được trùng với ai trên đời**.
   *(VD: `22001635_hovaten_cloud`)*
5. Cuộn xuống cuối luôn, không cần chỉnh gì thêm, bấm **CREATE**.

### BƯỚC 2: Cấp Quyền Đăng Nhập Cho Máy Tính Bằng GCloud CLI
Ở bước này, chúng ta sẽ lấy 1 tấm vé vô hình để Docker có quyền đẩy file lên cái thư mục Web bạn vừa tạo.
1. Mở Terminal (Cửa sổ dòng lệnh) của máy tính hoặc trong VS Code.
2. Gõ câu lệnh sau:
   ```bash
   gcloud auth application-default login
   ```
3. Trình duyệt Web sẽ tự nhảy lên. Bạn chọn vào tài khoản Google bạn đã dùng tạo Bucket, kéo xuống bấm **Allow (Cho phép)**.
4. Tắt nốt Web đó, quay lại Terminal.

### BƯỚC 3: Kích Hoạt Khối Động Cơ (Docker Compose)
1. Hãy tìm mở Terminal ở đứng đúng tại ngay thư mục chứa file `docker-compose.yml` của đồ án này.
2. Trong đó, gõ đoạn lệnh sau (Thay chỗ `ten_bucket_cua_ban` thành tên bạn vừa tạo ở BƯỚC 1 nhé!):

   ```powershell
   $env:GCS_BUCKET_NAME="ten_bucket_cua_ban"
   docker-compose up -d --build --force-recreate
   ```
   *(Nhớ Enter cho lệnh nó chạy. Lần đầu sẽ tốn tầm 3-5 phút tải tài nguyên).*

### BƯỚC 4: Kiểm Tra Dữ Liệu Chạy Lên Mây ☁️
Làm sao để biết mình đã thành công?
1. Bạn gõ lệnh này xem log hệ thống: `docker logs -f ingestion-service`
2. Nếu nó hiện ra xanh rực báo chữ `✅ THÀNH CÔNG UPLOAD LÊN GCS CLOUD...` thì xin chúc mừng bạn! 🎉
3. Bạn bây giờ có thể quay lại trang web **Google Cloud (Mục Bucket lúc nãy)**, ấn Refresh F5 là thấy "cơn mưa" các tệp kết thúc bằng đuôi `.parquet` xả vào liên hồi tăm tắp.

---

## 📈 Sử Dụng Databricks Để Phân Tích và Trực Quan Hoá

### Cách Chạy

Databricks sử dụng 2 cell trong Notebook:

**Cell 1 — Cài thư viện** (chạy một lần duy nhất):
```python
%pip install gcsfs google-auth pandas pyarrow
```

**Cell 2 — Toàn bộ pipeline** (copy từ file `databricks-artifacts/spark_processing.py`):
Dán toàn bộ nội dung file đó vào cell này rồi nhấn **Shift + Enter**.

Sau khi chạy xong, bảng dữ liệu hiện ra ở dưới. Bấm **(+) → Visualization → Bar Chart**, đặt:
- **X axis**: `window_start`
- **Y axis**: `total_revenue`

**Cell 3 — Tự động refresh** (tuỳ chọn, dán thêm vào cuối để biểu đồ tự cập nhật):
```python
import time

REFRESH_INTERVAL = 30  # cập nhật mỗi 30 giây

while True:
    parquet_files = fs.glob(f"{GCS_BUCKET}/*.parquet")
    all_dfs = [pd.read_parquet(fs.open(f, "rb")) for f in parquet_files]
    bronze_pandas = pd.concat(all_dfs, ignore_index=True)
    bronze_df = spark.createDataFrame(bronze_pandas)
    silver_df = (bronze_df.filter(col("amount") > 0)
                 .withColumn("order_timestamp", col("timestamp").cast("timestamp"))
                 .drop("timestamp").dropna(subset=["order_id","product_id","order_timestamp"]))
    gold_df = (silver_df.groupBy(window(col("order_timestamp"), "1 minute"))
               .agg(_sum("amount").alias("total_revenue"), count("order_id").alias("total_orders"))
               .select(col("window.start").alias("window_start"),
                       col("window.end").alias("window_end"),
                       col("total_revenue"), col("total_orders"))
               .orderBy("window_start"))
    total_rev = silver_df.agg(_sum("amount")).collect()[0][0]
    print(f"🔄 [{pd.Timestamp.now().strftime('%H:%M:%S')}] {len(parquet_files)} files | ${total_rev:,.2f} USD")
    display(gold_df)
    time.sleep(REFRESH_INTERVAL)
```

---

### ⚠️ Giải Thích Kiến Trúc và Các Giới Hạn của Databricks Serverless

#### Cách chuẩn (Production) là gì?

Trên môi trường Databricks **Enterprise hoặc Classic Cluster**, cách chính thống để xử lý dữ liệu Real-time từ Cloud Storage là:

```
Cloud Storage (GCS) → Auto Loader (cloudFiles) → readStream → Delta Lake → writeStream
```

Cụ thể, pipeline này sẽ dùng `spark.readStream` kết hợp **Auto Loader** của Databricks để tự động phát hiện file `.parquet` mới trên GCS ngay khi chúng xuất hiện, xử lý qua Medallion Architecture rồi ghi kết quả liên tục vào **Delta Lake** — một định dạng table có khả năng ACID và versioning. Đây là chuẩn công nghiệp thực sự.

#### Tại sao đồ án này KHÔNG dùng cách đó?

Vì chúng ta đang dùng **Databricks Community Edition** với **Serverless Compute** — một môi trường có nhiều hạn chế đáng kể:

| Hạn chế | Lý do kỹ thuật | Ảnh hưởng thực tế |
|---|---|---|
| ❌ Không set được Hadoop config (`fs.gs.*`) | Serverless không cho phép thay đổi cấu hình Hadoop runtime | Không kết nối GCS bằng Hadoop GCS Connector |
| ❌ Không truy cập JVM trực tiếp (`spark.sparkContext._jsc`) | Môi trường Serverless cô lập JVM để tăng bảo mật | Không thể inject config vào Spark theo cách trực tiếp |
| ❌ Google không cho tạo Service Account Key | Chính sách bảo mật tổ chức (Organization Policy) | Không có file `.json` để xác thực |
| ❌ `spark.readStream` từ GCS không hoạt động | Phụ thuộc vào Hadoop Connector, mà Serverless không hỗ trợ | Không streaming thật sự, chỉ batch |
| ❌ Auto Loader (`cloudFiles`) không đọc được GCS | Yêu cầu cấu hình GCS Connector, bị chặn như trên | Không dùng được tính năng chủ lực của Databricks |

#### Giải pháp thực tế đã áp dụng

Đồ án đã giải quyết tất cả các hạn chế trên bằng cách dùng **thư viện Python `gcsfs`** kết hợp **OAuth Refresh Token** (lấy từ file xác thực ADC do `gcloud auth application-default login` tạo ra):

```
gcsfs (Python) → đọc parquet → pandas DataFrame → spark.createDataFrame() → Medallion Architecture → display()
```

- **Xác thực:** OAuth Refresh Token (không bao giờ hết hạn, không cần Service Account Key)
- **Đọc GCS:** Qua thư viện Python `gcsfs`, không qua Hadoop
- **"Near Real-time":** Vòng lặp Python tự động refresh mỗi 30 giây
- **Xử lý dữ liệu:** Vẫn dùng Spark DataFrame và Medallion Architecture (Bronze → Silver → Gold) đúng chuẩn

#### So sánh 3 mức triển khai

```
PRODUCTION (Databricks Enterprise + Classic Cluster)
  └── Auto Loader + readStream + Delta Lake
  └── Cập nhật real-time liên tục (sub-second)

NÂNG CAO (Databricks Classic Cluster - không Serverless)
  └── spark.readStream + Hadoop GCS Connector + parquet
  └── Cập nhật theo trigger (vài giây/lần)

ĐỒ ÁN NÀY (Databricks Serverless - Community Edition)
  └── gcsfs + spark.createDataFrame + vòng lặp 30 giây
  └── Near Real-time (~30 giây/lần) ← Đang áp dụng
```

> **Kết luận:** Kiến trúc tổng thể (Kafka → GCS → Medallion Architecture → Visualization) là **hoàn toàn đúng và đủ điều kiện cho đồ án**. Điểm khác biệt duy nhất so với production là lớp kết nối GCS dùng Python thay vì Hadoop Connector — một sự đánh đổi hợp lý do giới hạn của môi trường miễn phí.

---

### Dọn dẹp chiến trường 🧹
Khi đã nộp xong đồ án, hoặc thầy giáo đã chấm điểm xong, nhớ tắt máy chủ ảo kẻo tốn RAM bằng một câu lệnh:
```bash
docker-compose down -v
```
Gõ xong máy tính của bạn sẽ quay lại trạng thái mát mẻ bình thường!
