import os
import time
import requests
from faker import Faker
import random
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://localhost:8000/orders")
DELAY_SECONDS = float(os.getenv("DELAY_SECONDS", 2.0))

fake = Faker()

def generate_order():
    return {
        "customer_id": str(fake.uuid4()),
        "product_id": f"PROD-{random.randint(1000, 9999)}",
        "amount": round(random.uniform(10.0, 500.0), 2),
        "timestamp": fake.iso8601()
    }

def run_generator():
    logger.info(f"Starting mock data generator. Sending to {ORDER_SERVICE_URL} every {DELAY_SECONDS} seconds.")
    # Đợi vài giây để đảm bảo service order đã lên
    time.sleep(5)
    
    while True:
        order_data = generate_order()
        try:
            response = requests.post(ORDER_SERVICE_URL, json=order_data)
            if response.status_code == 201:
                logger.info(f"Successfully generated order: {order_data['amount']} USD")
            else:
                logger.error(f"Failed to send order. Status code: {response.status_code}, Response: {response.text}")
        except requests.exceptions.RequestException as e:
            logger.error(f"Connection error: {e}. Retrying in {DELAY_SECONDS} seconds...")
            
        time.sleep(DELAY_SECONDS)

if __name__ == "__main__":
    run_generator()
