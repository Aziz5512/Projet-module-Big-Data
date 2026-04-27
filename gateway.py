"""
IoT Gateway (Producer)
Reads sensor records from sensors.csv and streams them to Kafka.
Classifies each reading and routes to the correct topic.

Usage:
    python gateway.py [--rows 6] [--delay 2] [--inject-critical]
"""
import argparse
import json
import time
import datetime
import pandas as pd
from kafka import KafkaProducer

# ── Kafka ────────────────────────────────────────────────────
BOOTSTRAP = "localhost:9092"

METRIC_TOPIC = {
    "HeartRate":       "patient.heartrate",
    "Temperature":     "patient.temperature",
    "OxygenLevel":     "patient.oxygenlevel",
    "BloodPressure":   "patient.bloodpressure",
    "RespiratoryRate": "patient.respiratoryrate",
}

# ── Thresholds ───────────────────────────────────────────────
THRESHOLDS = {
    "HeartRate":       {"normal": (60, 100), "warning": (50, 120), "critical_low": 40, "critical_high": 150},
    "Temperature":     {"normal": (36.1, 37.2), "warning_high": 38.0, "critical_high": 39.5, "critical_low": 35},
    "OxygenLevel":     {"normal": (95, 100), "warning_low": 93, "critical_low": 90},
    "BloodPressure":   {"normal": (80, 120), "warning_high": 130, "critical_high": 180, "critical_low": 70},
    "RespiratoryRate": {"normal": (12, 20), "warning_low": 10, "warning_high": 24, "critical_low": 8, "critical_high": 30},
}

def classify(metric, value):
    t = THRESHOLDS.get(metric, {})
    lo, hi = t.get("normal", (0, 9999))

    if metric == "HeartRate":
        if value < t["critical_low"] or value > t["critical_high"]:  return "critical"
        if value < t["warning"][0]   or value > t["warning"][1]:     return "warning"
    elif metric == "Temperature":
        if value > t["critical_high"] or value < t["critical_low"]:  return "critical"
        if value > t["warning_high"]:                                 return "warning"
    elif metric == "OxygenLevel":
        if value < t["critical_low"]:   return "critical"
        if value < t["warning_low"]:    return "warning"
    elif metric == "BloodPressure":
        if value > t["critical_high"] or value < t["critical_low"]:  return "critical"
        if value > t["warning_high"]:                                 return "warning"
    elif metric == "RespiratoryRate":
        if value < t["critical_low"] or value > t["critical_high"]:  return "critical"
        if value < t["warning_low"]  or value > t["warning_high"]:   return "warning"
    return "normal"

ICONS = {"normal": "🟢", "warning": "🟡", "critical": "🔴"}

def stream(rows, delay, inject_critical):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    df = pd.read_csv("sensors.csv").iloc[:rows, :]

    # Optionally append a synthetic critical record
    if inject_critical:
        df = pd.concat([df, pd.DataFrame([{
            "Timestamp": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "PatientID": "P-0001", "DeviceID": "DEV-HR-001",
            "DeviceType": "HeartRateMonitor", "Metric": "HeartRate",
            "Value": 35.0, "Unit": "bpm",
        }])], ignore_index=True)
        print("💉  Injected synthetic CRITICAL HeartRate=35 bpm for P-0001")

    for _, row in df.iterrows():
        metric = row["Metric"]
        value  = float(row["Value"])
        level  = classify(metric, value)

        doc = {
            "timestamp":  str(datetime.datetime.utcnow().isoformat()) + "Z",
            "patientId":  row["PatientID"],
            "deviceId":   row["DeviceID"],
            "deviceType": row["DeviceType"],
            "metric":     metric,
            "value":      value,
            "unit":       row["Unit"],
            "alertLevel": level,
            "date":       str(datetime.datetime.utcnow().date()),
            "time":       str(datetime.datetime.utcnow().time())[:5],
        }

        # Send to metric topic
        metric_topic = METRIC_TOPIC.get(metric, "patient.heartrate")
        producer.send(metric_topic, doc)

        # Send to alert topic if needed
        if level == "critical":
            producer.send("patient.alerts.critical", doc)
        elif level == "warning":
            producer.send("patient.alerts.warning", doc)

        icon = ICONS[level]
        print(f"{icon} [{level.upper():8s}] {row['PatientID']} | {metric:16s} = {value:6.1f} {row['Unit']:12s} → {metric_topic}")

        time.sleep(delay)
        producer.flush()

    producer.close()
    print("\n✅  All records streamed.")

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=20, help="Number of CSV rows to stream")
    p.add_argument("--delay", type=float, default=2.0, help="Seconds between messages")
    p.add_argument("--inject-critical", action="store_true", help="Append a synthetic critical reading")
    args = p.parse_args()
    stream(args.rows, args.delay, args.inject_critical)
