import json
import time
import uuid
import random
from concurrent.futures import ThreadPoolExecutor
from kafka import KafkaProducer

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'clickstream_events'

ACTIONS = ['view', 'add_to_cart', 'checkout', 'remove_cart']
ACTION_WEIGHTS = [0.60, 0.25, 0.10, 0.05]

PRODUCTS = {
    "prod_5501": 500000,
    "prod_5502": 250000,
    "prod_5503": 1200000,
    "prod_5504": 350000,
    "prod_5505": 890000
}

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    linger_ms=5,
    batch_size=32768
)

def create_clickstream_event():
    user_num = random.randint(1000, 9999)
    product_id = random.choice(list(PRODUCTS.keys()))
    return {
        "event_id": f"evt_{uuid.uuid4().hex[:8]}",
        "user_id": f"usr_{user_num}",
        "session_id": f"sess_{uuid.uuid4().hex[:6]}",
        "action": random.choices(ACTIONS, weights=ACTION_WEIGHTS)[0],
        "product_id": product_id,
        "price_vnd": PRODUCTS[product_id],
        "timestamp": int(time.time())
    }

def worker_send(num_events, thread_id):
    for i in range(num_events):
        event = create_clickstream_event()
        producer.send(
            TOPIC_NAME,
            key=event["user_id"].encode('utf-8'),
            value=event
        )
        if (i + 1) % 500 == 0:
            print(f"[Thread-{thread_id}] Đã gửi {i + 1}/{num_events} sự kiện")
    producer.flush()

if __name__ == "__main__":
    NUM_THREADS = 4
    EVENTS_PER_THREAD = 2500
    print(f"Bắt đầu đẩy {NUM_THREADS * EVENTS_PER_THREAD} bản ghi vào Kafka topic '{TOPIC_NAME}'...")
    
    with ThreadPoolExecutor(max_workers=NUM_THREADS) as executor:
        for t_id in range(NUM_THREADS):
            executor.submit(worker_send, EVENTS_PER_THREAD, t_id + 1)
            
    print("Hoàn tất đẩy dữ liệu vào Kafka!")