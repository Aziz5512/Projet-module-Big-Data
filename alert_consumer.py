"""
Alert Consumer — subscribes to patient.alerts.critical and patient.alerts.warning.
Prints emergency banners and persists alerts to MongoDB.

Usage:
    python alert_consumer.py
"""
import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime

BOOTSTRAP = "localhost:9092"
MONGO_URI = "mongodb://root:root@localhost:27017/admin"
DB_NAME   = "iot_hospital"

mongo  = MongoClient(MONGO_URI)
alerts_col = mongo[DB_NAME]["alerts"]

consumer = KafkaConsumer(
    "patient.alerts.critical",
    "patient.alerts.warning",
    bootstrap_servers=BOOTSTRAP,
    group_id="alert-monitor",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

THRESHOLDS = {
    "HeartRate":       {"normal": "60–100 bpm",   "unit": "bpm"},
    "Temperature":     {"normal": "36.1–37.2 °C", "unit": "°C"},
    "OxygenLevel":     {"normal": "95–100 SpO₂%", "unit": "SpO2%"},
    "BloodPressure":   {"normal": "80–120 mmHg",  "unit": "mmHg"},
    "RespiratoryRate": {"normal": "12–20 b/min",  "unit": "breaths/min"},
}

print("🚨  ALERT MONITOR ACTIVE — listening on patient.alerts.critical & patient.alerts.warning")
print("     Press Ctrl+C to stop.\n")

try:
    for msg in consumer:
        doc   = msg.value
        level = doc.get("alertLevel", "warning").upper()
        topic = msg.topic

        if level == "CRITICAL":
            print("=" * 60)
            print(f"🔴🔴  CRITICAL ALERT  🔴🔴")
        else:
            print("-" * 60)
            print(f"🟡  WARNING ALERT")

        metric = doc.get("metric","?")
        normal = THRESHOLDS.get(metric, {}).get("normal","—")
        print(f"   Patient   : {doc.get('patientId')}")
        print(f"   Device    : {doc.get('deviceId')}  ({doc.get('deviceType')})")
        print(f"   Metric    : {metric}")
        print(f"   Value     : {doc.get('value')} {doc.get('unit')}")
        print(f"   Normal    : {normal}")
        print(f"   Time      : {doc.get('timestamp')}")
        print(f"   Topic     : {topic}")
        if level == "CRITICAL":
            print("=" * 60)
        else:
            print("-" * 60)
        print()

        # Persist to MongoDB alerts collection
        alert_doc = {**doc, "receivedAt": datetime.utcnow().isoformat() + "Z", "topic": topic}
        alerts_col.insert_one(alert_doc)

except KeyboardInterrupt:
    print("\n🛑  Alert monitor stopped.")
finally:
    consumer.close()
    mongo.close()
