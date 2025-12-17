import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime

# الاتصال بـ MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["kafka_project"]
collection = db["sensor_data"]

# الاتصال بـ Kafka
consumer = KafkaConsumer(
    'sensors',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    enable_auto_commit=True
)

print("📦 Storage Consumer started...")

try:
    for message in consumer:
        data = message.value

        # إضافة وقت الإدخال
        data["stored_at"] = datetime.now()

        # تخزين في MongoDB
        collection.insert_one(data)

        print("Stored:", data)

except KeyboardInterrupt:
    print("✅ Saved to MongoDB:")
