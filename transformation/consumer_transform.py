import json
from kafka import KafkaConsumer
from collections import defaultdict
import time

# الاتصال بـ Kafka
consumer = KafkaConsumer(
    'sensors',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest'
)

print("Transformation Consumer started...")

# لتجميع القيم
values_buffer = defaultdict(list)

for message in consumer:
    data = message.value

    sensor_id = data["sensor_id"]
    value = data["value"]
    timestamp = data["timestamp"]

    # 🔍 فلترة القيم غير المنطقية
    if value < 0 or value > 100:
        print("Invalid value filtered:", data)
        continue

    # 📥 تجميع القيم
    values_buffer[sensor_id].append(value)

    # 📊 حساب المتوسط كل 5 قيم
    if len(values_buffer[sensor_id]) == 5:
        avg_value = sum(values_buffer[sensor_id]) / 5

        transformed_data = {
            "sensor_id": sensor_id,
            "average": round(avg_value, 2),
            "timestamp": int(time.time())
        }

        print("Transformed data:", transformed_data)

        # إعادة التفريغ بعد الحساب
        values_buffer[sensor_id].clear()
