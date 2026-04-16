import os
import json
import logging
from confluent_kafka import Consumer, KafkaError
import pandas as pd
from datetime import datetime
import time

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = "ecommerce_orders"
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "./data")
GCS_BUCKET = os.getenv("GCS_BUCKET", "")  # Tên bucket GCS mới thêm vào
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 10))  # Số lượng messages mỗi file parquet
POLL_TIMEOUT = 1.0

# Tạo thư mục output nếu chưa có
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Cấu hình Kafka Consumer
conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'ingestion-group-v2', # Thay đổi Group để force đọc lại từ đầu Earliest
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False # Chống commit ảo khi chưa lưu Parquet
}

def check_kafka_connection():
    while True:
        try:
            consumer = Consumer(conf)
            consumer.list_topics(timeout=5)
            logger.info(f"Successfully connected to Kafka Broker at {KAFKA_BROKER}")
            return consumer
        except Exception as e:
            logger.warning(f"Waiting for Kafka Broker... {e}")
            time.sleep(5)

consumer = check_kafka_connection()
consumer.subscribe([TOPIC_NAME])

def process_messages():
    messages = []
    logger.info("Ingestion Service is starting to consume messages...")
    
    try:
        while True:
            msg = consumer.poll(POLL_TIMEOUT)
            
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f'Kafka error: {msg.error()}')
                    break

            # Parse message
            try:
                record = json.loads(msg.value().decode('utf-8'))
                messages.append(record)
                # Bắt log chi tiết xem có chộp được đơn nào không
                print(f"DEBUG: 📥 Đã chộp được đơn hàng {record['order_id']} | Tổng số trong Batch: {len(messages)}/{BATCH_SIZE}", flush=True)
            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode message: {e}")

            # Lưu thành file Parquet nếu đủ batch size
            if len(messages) >= BATCH_SIZE:
                print(f"\nDEBUG: 🚀 Đã đủ {BATCH_SIZE} đơn, đang chuản bị đẩy lên GCS...", flush=True)
                df = pd.DataFrame(messages)
                timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
                
                if GCS_BUCKET:
                    file_path = f"gs://{GCS_BUCKET}/orders_batch_{timestamp_str}.parquet"
                    try:
                        # Đẩy thẳng file Parquet lên trên GCS Cloud
                        df.to_parquet(file_path, engine='pyarrow')
                        print(f"DEBUG: ✅ THÀNH CÔNG UPLOAD LÊN GCS CLOUD: {file_path}", flush=True)
                    except Exception as upload_err:
                        print(f"DEBUG: ❌ LỖI KHI UPLOAD GCS: {upload_err}", flush=True)
                else:
                    # Lưu local
                    file_path = os.path.join(OUTPUT_DIR, f"orders_batch_{timestamp_str}.parquet")
                    df.to_parquet(file_path, engine='pyarrow')
                    print(f"DEBUG: Saved batch to local: {file_path}", flush=True)
                
                # Commit offset sau khi đã lữu thành công
                consumer.commit(asynchronous=False)
                # Reset messages list for next batch
                messages.clear()
                
    except KeyboardInterrupt:
        logger.info("Shutting down ingestion service...")
    finally:
        # Close down consumer to commit final offsets.
        consumer.close()

if __name__ == "__main__":
    process_messages()
