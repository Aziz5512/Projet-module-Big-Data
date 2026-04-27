"""
Spark Streaming Job
Reads from all patient.* Kafka topics, evaluates alert thresholds,
writes classified readings and alerts to MongoDB.

Submit with:
    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.mongodb.spark:mongo-spark-connector_2.12:10.2.0 \
      spark_streaming.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, when, lit, current_timestamp, to_json, struct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

KAFKA_BROKER  = "kafka:29092"   # internal Docker hostname
MONGO_URI     = "mongodb://root:root@mongodb:27017/iot_hospital?authSource=admin"

SCHEMA = StructType([
    StructField("timestamp",  StringType()),
    StructField("patientId",  StringType()),
    StructField("deviceId",   StringType()),
    StructField("deviceType", StringType()),
    StructField("metric",     StringType()),
    StructField("value",      DoubleType()),
    StructField("unit",       StringType()),
    StructField("alertLevel", StringType()),
    StructField("date",       StringType()),
    StructField("time",       StringType()),
])

spark = SparkSession.builder \
    .appName("IoT-PatientMonitor-Streaming") \
    .config("spark.mongodb.output.uri", MONGO_URI) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Read from Kafka ──────────────────────────────────────────
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe",
            "patient.heartrate,patient.temperature,patient.oxygenlevel,"
            "patient.bloodpressure,patient.respiratoryrate") \
    .option("startingOffsets", "latest") \
    .load()

parsed = raw.select(
    from_json(col("value").cast("string"), SCHEMA).alias("data")
).select("data.*")

# ── Threshold classification ─────────────────────────────────
classified = parsed.withColumn(
    "sparkAlertLevel",
    when(
        (col("metric") == "HeartRate") &
        ((col("value") < 40) | (col("value") > 150)), "critical"
    ).when(
        (col("metric") == "HeartRate") &
        ((col("value") < 50) | (col("value") > 120)), "warning"
    ).when(
        (col("metric") == "Temperature") &
        ((col("value") > 39.5) | (col("value") < 35)), "critical"
    ).when(
        (col("metric") == "Temperature") & (col("value") > 38.0), "warning"
    ).when(
        (col("metric") == "OxygenLevel") & (col("value") < 90), "critical"
    ).when(
        (col("metric") == "OxygenLevel") & (col("value") < 93), "warning"
    ).when(
        (col("metric") == "BloodPressure") &
        ((col("value") > 180) | (col("value") < 70)), "critical"
    ).when(
        (col("metric") == "BloodPressure") & (col("value") > 130), "warning"
    ).when(
        (col("metric") == "RespiratoryRate") &
        ((col("value") < 8) | (col("value") > 30)), "critical"
    ).when(
        (col("metric") == "RespiratoryRate") &
        ((col("value") < 10) | (col("value") > 24)), "warning"
    ).otherwise("normal")
).withColumn("processedAt", current_timestamp())

# ── Write all readings to MongoDB ────────────────────────────
def write_to_mongo(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    batch_df.write \
        .format("mongodb") \
        .mode("append") \
        .option("database", "iot_hospital") \
        .option("collection", "sensor_readings") \
        .save()

    alerts = batch_df.filter(col("sparkAlertLevel") != "normal")
    if alerts.count() > 0:
        alerts.write \
            .format("mongodb") \
            .mode("append") \
            .option("database", "iot_hospital") \
            .option("collection", "alerts") \
            .save()
        print(f"[Batch {batch_id}] ⚡ {alerts.count()} alerts written to MongoDB")

query = classified.writeStream \
    .foreachBatch(write_to_mongo) \
    .outputMode("append") \
    .option("checkpointLocation", "/tmp/spark_checkpoint") \
    .start()

print("🚀  Spark Streaming job running. Waiting for data…")
query.awaitTermination()
