import json
import time
import random
from kafka import KafkaProducer

# الاتصال بـ Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = 'sensors'  # نفس الـ Topic الذي أنشأته

# محاكاة تدفق بيانات الحساسات
sensor_ids = [1, 2, 3]  # مثال على 3 حساسات

try:
    while True:
        for sensor_id in sensor_ids:
            data = {
                "sensor_id": sensor_id,
                "value": round(random.uniform(20.0, 30.0), 2),  # قيمة عشوائية بين 20 و 30
                "timestamp": int(time.time())
            }
            producer.send(topic, value=data)
            print(f"Sent: {data}")
        time.sleep(2)  # إرسال البيانات كل 2 ثانية

except KeyboardInterrupt:
    print("Producer stopped")
