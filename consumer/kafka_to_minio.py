import boto3
from confluent_kafka import Consumer
import json
import pandas as pd
from datetime import datetime
import os
from dotenv import load_dotenv

# -----------------------------
# Load secrets from .env
# -----------------------------
load_dotenv()

# Khởi tạo Confluent Kafka Consumer
conf = {
    'bootstrap.servers': os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:29092"),
    'group.id': os.getenv("KAFKA_GROUP", "minio-landing-group-v5"), # Đổi group mới để vét cạn data
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)

# Đăng ký lắng nghe các topics
topics = [
    'banking_server.public.customers',
    'banking_server.public.accounts',
    'banking_server.public.transactions'
]
consumer.subscribe(topics)

# MinIO client
s3 = boto3.client(
    's3',
    endpoint_url=os.getenv("MINIO_ENDPOINT"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY")
)

bucket = os.getenv("MINIO_BUCKET")

# Create bucket if not exists
if bucket not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
    s3.create_bucket(Bucket=bucket)

# Consume and write function
def write_to_minio(table_name, records):
    if not records:
        return
    df = pd.DataFrame(records)
    date_str = datetime.now().strftime('%Y-%m-%d')
    file_path = f'{table_name}_{date_str}.parquet'
    df.to_parquet(file_path, engine='fastparquet', index=False)
    s3_key = f'{table_name}/date={date_str}/{table_name}_{datetime.now().strftime("%H%M%S%f")}.parquet'
    s3.upload_file(file_path, bucket, s3_key)
    os.remove(file_path)
    print(f'✅ Uploaded {len(records)} records to s3://{bucket}/{s3_key}')

# Batch consume
batch_size = 50
buffer = {t: [] for t in topics}

print("✅ Connected via Confluent-Kafka. Listening for messages...")

try:
    while True:
        # Lấy tin nhắn (đợi tối đa 1.0 giây)
        msg = consumer.poll(1.0)

        if msg is None:
            continue
        if msg.error():
            print(f"⚠️ Kafka Error: {msg.error()}")
            continue

        # Giải mã tin nhắn
        topic = msg.topic()
        val = msg.value()
        
        if val:
            event = json.loads(val.decode('utf-8'))
            payload = event.get("payload", {})
            record = payload.get("after")

            if record:
                buffer[topic].append(record)
                print(f"[{topic}] -> {record}")  # Debugging

            # Khi đủ batch_size thì ghi xuống MinIO
            if len(buffer[topic]) >= batch_size:
                write_to_minio(topic.split('.')[-1], buffer[topic])
                buffer[topic] = []

except KeyboardInterrupt:
    print("\n🛑 Đã dừng Consumer.")
finally:
    # Đóng kết nối gọn gàng
    consumer.close()