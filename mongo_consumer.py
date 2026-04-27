"""
Normal Consumer — subscribes to all metric topics and writes every reading to MongoDB.

Usage:
    python mongo_consumer.py
"""
import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime

BOOTSTRAP  = "localhost:9092"
MONGO_URI  = "mongodb://root:root@localhost:27017/admin"
DB_NAME    = "iot_hospital"

TOPICS = [
    "patient.heartrate",
    "patient.temperature",
    "patient.oxygenlevel",
    "patient.bloodpressure",
    "patient.respiratoryrate",
]

mongo    = MongoClient(MONGO_URI)
db       = mongo[DB_NAME]
readings = db["sensor_readings"]

consumer = KafkaConsumer(
    *TOPICS,
    bootstrap_servers=BOOTSTRAP,
    group_id="mongo-writer",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"📥  Listening on {len(TOPICS)} topics — writing to MongoDB/{DB_NAME}/sensor_readings")
print("     Press Ctrl+C to stop.\n")

try:
    for msg in consumer:
        doc = msg.value
        result = readings.insert_one(doc)
        level = doc.get("alertLevel", "normal")
        icons = {"normal": "🟢", "warning": "🟡", "critical": "🔴"}
        print(f"{icons.get(level,'⚪')} Stored | {doc.get('patientId')} | {doc.get('metric'):16s} = {doc.get('value'):6.1f} | _id={result.inserted_id}")
except KeyboardInterrupt:
    print("\n🛑  Consumer stopped.")
finally:
    consumer.close()
    mongo.close()
