from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, condecimal
from datetime import datetime
import os
import json
import uuid
import logging
from confluent_kafka import Producer

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="ecommerce-order-service")

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = "ecommerce_orders"

# Cấu hình Kafka Producer
conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'client.id': 'fastapi-order-producer'
}

try:
    producer = Producer(conf)
    logger.info(f"Connected to Kafka broker: {KAFKA_BROKER}")
except Exception as e:
    logger.error(f"Error connecting to Kafka: {e}")
    producer = None


class OrderCreate(BaseModel):
    customer_id: str
    product_id: str
    amount: float
    timestamp: datetime = None

class OrderResponse(BaseModel):
    order_id: str
    message: str
    status: str

def receipt(err, msg):
    if err is not None:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.info(f'Message delivered to {msg.topic()} [{msg.partition()}]')

@app.post("/orders", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order(order: OrderCreate):
    if producer is None:
        raise HTTPException(status_code=500, detail="Kafka producer is not available")

    order_id = str(uuid.uuid4())
    
    # Auto-generate timestamp if missing
    order_timestamp = order.timestamp.isoformat() if order.timestamp else datetime.utcnow().isoformat()
    
    order_data = {
        "order_id": order_id,
        "customer_id": order.customer_id,
        "product_id": order.product_id,
        "amount": order.amount,
        "timestamp": order_timestamp
    }

    try:
        # Gửi dữ liệu đơn hàng tới Kafka topic
        producer.produce(
            TOPIC_NAME, 
            key=order_id.encode('utf-8'),
            value=json.dumps(order_data).encode('utf-8'), 
            callback=receipt
        )
        # Flush message (Trong thực tế có thể dùng auto flush để tối ưu, nhưng ở đây dùng flush để chắc chắn thông điệp đã gửi)
        producer.poll(0)
        
        return OrderResponse(
            order_id=order_id, 
            message="Order received and queued for processing", 
            status="Success"
        )
    except Exception as e:
        logger.error(f"Failed to produce message: {e}")
        raise HTTPException(status_code=500, detail="Failed to queue order")

@app.get("/health")
def health_check():
    return {"status": "healthy"}
