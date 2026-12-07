import time
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from kafka import KafkaProducer

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'clickstream_events'
TOTAL_LOGS = 10000
THREADS = 10

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    linger_ms=10,
    batch_size=65536
)

def send_batch(count):
    for i in range(count):
        user_id = f"usr_{1000 + (i % 500)}"
        event = {
            "event_id": f"evt_{uuid.uuid4().hex[:8]}",
            "user_id": user_id,
            "session_id": "sess_benchmark",
            "action": "add_to_cart" if i % 4 == 0 else "view",
            "product_id": "prod_5501",
            "price_vnd": 500000,
            "timestamp": int(time.time())
        }
        producer.send(TOPIC_NAME, key=user_id.encode('utf-8'), value=event)

if __name__ == "__main__":
    print(f"Đang thực hiện Stress Test với {TOTAL_LOGS} bản ghi trên {THREADS} luồng...")
    start_time = time.time()

    with ThreadPoolExecutor(max_workers=THREADS) as executor:
        for _ in range(THREADS):
            executor.submit(send_batch, TOTAL_LOGS // THREADS)
    producer.flush()

    end_time = time.time()
    duration = end_time - start_time
    throughput = TOTAL_LOGS / duration
    avg_latency_ms = (duration / TOTAL_LOGS) * 1000

    print("\n================ KẾT QUẢ BENCHMARK ================")
    print(f"Tổng số log đã gửi     : {TOTAL_LOGS} bản ghi")
    print(f"Tổng thời gian thực thi: {duration:.4f} giây")
    print(f"Thông lượng đạt được   : {throughput:.0f} logs/giây")
    print(f"Độ trễ trung bình/log  : {avg_latency_ms:.4f} ms")
    print("===================================================")