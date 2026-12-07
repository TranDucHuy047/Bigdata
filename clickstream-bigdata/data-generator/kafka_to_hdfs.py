import time
import socket
import datetime
from kafka import KafkaConsumer
from hdfs import InsecureClient
from hdfs.util import HdfsError

# Tự động ánh xạ hostname nội bộ của Docker (datanode, namenode) về 127.0.0.1
# Giúp WebHDFS Redirect 307 hoạt động trơn tru trên máy Host mà không cần sửa file hosts
_orig_getaddrinfo = socket.getaddrinfo
def _custom_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    if host in ('datanode', 'namenode'):
        host = '127.0.0.1'
    return _orig_getaddrinfo(host, port, family, type, proto, flags)
socket.getaddrinfo = _custom_getaddrinfo

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'clickstream_events'
HDFS_URL = 'http://localhost:9870'
HDFS_DIR = '/clickstream/logs'

BATCH_SIZE = 2000
FLUSH_INTERVAL_SEC = 10  # Tự động đẩy xuống HDFS sau mỗi 10 giây kể cả khi ít log

hdfs_client = InsecureClient(HDFS_URL, user='root')
hdfs_client.makedirs(HDFS_DIR)

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_BROKER],
    group_id='hdfs_batch_archiver_v2',
    auto_offset_reset='earliest',
    enable_auto_commit=False
)

def flush_to_hdfs(buffer):
    if not buffer:
        return
    timestamp_str = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    hdfs_file_path = f"{HDFS_DIR}/clickstream_{timestamp_str}.json"
    payload = "\n".join(buffer) + "\n"

    try:
        with hdfs_client.write(hdfs_file_path, encoding='utf-8', overwrite=True) as writer:
            writer.write(payload)
        print(f"[HDFS FLUSH] Đã ghi {len(buffer)} bản ghi vào {hdfs_file_path}")
        consumer.commit()
        buffer.clear()
    except Exception as e:
        print(f"[HDFS ERROR] Lỗi khi ghi file HDFS: {e}")

if __name__ == "__main__":
    print(f"Đang đồng bộ Kafka -> HDFS (Max Batch: {BATCH_SIZE} hoặc mỗi {FLUSH_INTERVAL_SEC}s)...")
    buffer = []
    last_flush_time = time.time()

    try:
        while True:
            msg_pack = consumer.poll(timeout_ms=1000)
            for tp, messages in msg_pack.items():
                for message in messages:
                    buffer.append(message.value.decode('utf-8'))

            now = time.time()
            is_batch_full = len(buffer) >= BATCH_SIZE
            is_time_expired = (len(buffer) > 0) and ((now - last_flush_time) >= FLUSH_INTERVAL_SEC)

            if is_batch_full or is_time_expired:
                flush_to_hdfs(buffer)
                last_flush_time = now
    except KeyboardInterrupt:
        print("\nNhận tín hiệu dừng (Ctrl+C). Đang xả nốt dữ liệu trong RAM xuống HDFS...")
    finally:
        flush_to_hdfs(buffer)
        consumer.close()
        print("Đã đóng kết nối an toàn.")