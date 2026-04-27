// MongoDB Initialization Script
// Runs automatically on first container start

db = db.getSiblingDB('iot_hospital');

// ── patients collection ──────────────────────────────────────
db.createCollection('patients');
db.patients.createIndex({ patientId: 1 }, { unique: true });

db.patients.insertMany([
  { patientId: "P-0001", name: "Ali Ben Salah",     dateOfBirth: "1985-06-15", gender: "M", ward: "Cardiology",   medicalHistory: ["hypertension"], assignedDevices: ["DEV-HR-001","DEV-TO-001"] },
  { patientId: "P-0002", name: "Fatma Trabelsi",    dateOfBirth: "1990-03-22", gender: "F", ward: "ICU",          medicalHistory: ["diabetes"],     assignedDevices: ["DEV-BP-001","DEV-HR-002"] },
  { patientId: "P-0003", name: "Mohamed Chaabane",  dateOfBirth: "1978-11-08", gender: "M", ward: "Neurology",    medicalHistory: [],               assignedDevices: ["DEV-TO-002","DEV-BP-002"] },
  { patientId: "P-0004", name: "Sonia Gharbi",      dateOfBirth: "1965-07-30", gender: "F", ward: "Cardiology",   medicalHistory: ["asthma"],       assignedDevices: ["DEV-HR-003","DEV-TO-003"] },
  { patientId: "P-0005", name: "Karim Mansouri",    dateOfBirth: "1972-01-14", gender: "M", ward: "Emergency",    medicalHistory: ["COPD"],         assignedDevices: ["DEV-BP-003","DEV-HR-004"] },
  { patientId: "P-0006", name: "Leila Hamdi",       dateOfBirth: "1988-09-05", gender: "F", ward: "Pulmonology",  medicalHistory: [],               assignedDevices: ["DEV-TO-004","DEV-BP-004"] },
  { patientId: "P-0007", name: "Youssef Belhaj",    dateOfBirth: "1955-12-20", gender: "M", ward: "Geriatrics",   medicalHistory: ["hypertension","diabetes"], assignedDevices: ["DEV-HR-005","DEV-BP-005"] },
  { patientId: "P-0008", name: "Amira Nasri",       dateOfBirth: "1995-04-11", gender: "F", ward: "ICU",          medicalHistory: [],               assignedDevices: ["DEV-TO-005","DEV-HR-001"] },
  { patientId: "P-0009", name: "Hedi Karoui",       dateOfBirth: "1960-08-28", gender: "M", ward: "Cardiology",   medicalHistory: ["arrhythmia"],   assignedDevices: ["DEV-BP-001","DEV-TO-001"] },
  { patientId: "P-0010", name: "Nadia Ferchichi",   dateOfBirth: "1982-02-17", gender: "F", ward: "Neurology",    medicalHistory: [],               assignedDevices: ["DEV-HR-002","DEV-BP-002"] }
]);

// ── devices collection ───────────────────────────────────────
db.createCollection('devices');
db.devices.createIndex({ deviceId: 1 }, { unique: true });

const deviceDefs = [
  { prefix: "DEV-HR", type: "HeartRateMonitor",  manufacturer: "Philips",   capabilities: ["HeartRate","RespiratoryRate"] },
  { prefix: "DEV-TO", type: "ThermoOximeter",    manufacturer: "Masimo",    capabilities: ["Temperature","OxygenLevel"]  },
  { prefix: "DEV-BP", type: "BloodPressureCuff", manufacturer: "Omron",     capabilities: ["BloodPressure"]              },
];
const devDocs = [];
deviceDefs.forEach(def => {
  for (let i = 1; i <= 5; i++) {
    devDocs.push({
      deviceId:     `${def.prefix}-${String(i).padStart(3,"0")}`,
      type:         def.type,
      manufacturer: def.manufacturer,
      capabilities: def.capabilities,
      installedAt:  new Date("2024-01-10T08:00:00Z"),
      patientId:    `P-${String(i).padStart(4,"0")}`
    });
  }
});
db.devices.insertMany(devDocs);

// ── sensor_readings collection ───────────────────────────────
db.createCollection('sensor_readings');
db.sensor_readings.createIndex({ patientId: 1, timestamp: -1 });
db.sensor_readings.createIndex({ alertLevel: 1 });
db.sensor_readings.createIndex({ metric: 1 });

// ── alerts collection ────────────────────────────────────────
db.createCollection('alerts');
db.alerts.createIndex({ patientId: 1, timestamp: -1 });
db.alerts.createIndex({ alertLevel: 1 });

print("✅  MongoDB initialized: patients, devices, sensor_readings, alerts");
