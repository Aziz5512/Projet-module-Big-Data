"""
Synthetic IoT Patient Dataset Generator
Generates ≥10,000 records for 10 patients, 3 device types, 4+ metrics
"""
import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

random.seed(42)
np.random.seed(42)

PATIENTS = [f"P-{str(i).zfill(4)}" for i in range(1, 11)]
DEVICE_MAP = {
    "HeartRateMonitor":   ["HeartRate", "RespiratoryRate"],
    "ThermoOximeter":     ["Temperature", "OxygenLevel"],
    "BloodPressureCuff":  ["BloodPressure"],
}
DEVICES = {
    "DEV-HR": "HeartRateMonitor",
    "DEV-TO": "ThermoOximeter",
    "DEV-BP": "BloodPressureCuff",
}
UNITS = {
    "HeartRate": "bpm",
    "Temperature": "°C",
    "OxygenLevel": "SpO2%",
    "BloodPressure": "mmHg",
    "RespiratoryRate": "breaths/min",
}

def random_value(metric, critical=False):
    if critical:
        ranges = {
            "HeartRate":       [(30, 40), (150, 180)],
            "Temperature":     [(33, 35), (39.5, 41)],
            "OxygenLevel":     [(82, 90)],
            "BloodPressure":   [(55, 70), (180, 200)],
            "RespiratoryRate": [(5, 8), (30, 38)],
        }
        r = random.choice(ranges[metric])
    else:
        ranges = {
            "HeartRate":       (60, 100),
            "Temperature":     (36.1, 37.2),
            "OxygenLevel":     (95, 100),
            "BloodPressure":   (80, 120),
            "RespiratoryRate": (12, 20),
        }
        r = ranges[metric]
    return round(random.uniform(r[0], r[1]), 1)

records = []
start_time = datetime(2024, 3, 1, 0, 0, 0)

for i in range(10200):
    patient = random.choice(PATIENTS)
    dev_prefix, dev_type = random.choice(list(DEVICES.items()))
    device_id = f"{dev_prefix}-{random.randint(1,5):03d}"
    metric = random.choice(DEVICE_MAP[dev_type])
    critical = random.random() < 0.05   # 5% critical readings
    value = random_value(metric, critical)
    ts = start_time + timedelta(seconds=i * 30)
    records.append({
        "Timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "PatientID": patient,
        "DeviceID": device_id,
        "DeviceType": dev_type,
        "Metric": metric,
        "Value": value,
        "Unit": UNITS[metric],
    })

df = pd.DataFrame(records)
df.to_csv("sensors.csv", index=False)
print(f"Generated {len(df)} records")
print(df["Metric"].value_counts())
print(df.head())
