from pymongo import MongoClient
import matplotlib.pyplot as plt
import pandas as pd

# الاتصال بـ MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["kafka_project"]
collection = db["sensor_data"]

# جلب البيانات من قاعدة البيانات
data = list(collection.find({}, {"_id": 0}))

if not data:
    print("لا توجد بيانات لعرضها")
    exit()

# تحويل البيانات إلى DataFrame
df = pd.DataFrame(data)

# ترتيب حسب الوقت
df = df.sort_values(by="timestamp")

# رسم المتوسط مع الزمن
plt.figure()
plt.plot(df["timestamp"], df["value"], marker='o')
plt.xlabel("Time")
plt.ylabel("Average Value")
plt.title("Sensor Data Visualization")
plt.grid(True)

plt.show()
