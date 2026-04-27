"""
Create all required Kafka topics for the IoT Patient Monitoring system.
Run once after Kafka starts.
"""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import time, sys

BOOTSTRAP = "localhost:9092"

TOPICS = [
    NewTopic(name="patient.heartrate",       num_partitions=3, replication_factor=1),
    NewTopic(name="patient.temperature",     num_partitions=3, replication_factor=1),
    NewTopic(name="patient.oxygenlevel",     num_partitions=3, replication_factor=1),
    NewTopic(name="patient.bloodpressure",   num_partitions=3, replication_factor=1),
    NewTopic(name="patient.respiratoryrate", num_partitions=3, replication_factor=1),
    NewTopic(name="patient.alerts.critical", num_partitions=1, replication_factor=1),
    NewTopic(name="patient.alerts.warning",  num_partitions=1, replication_factor=1),
]

# Wait for Kafka to be ready
for attempt in range(15):
    try:
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, client_id="topic-creator")
        break
    except Exception as e:
        print(f"Waiting for Kafka ({attempt+1}/15)…")
        time.sleep(5)
else:
    print("❌  Cannot connect to Kafka"); sys.exit(1)

try:
    admin.create_topics(new_topics=TOPICS, validate_only=False)
    print("✅  Topics created:")
    for t in TOPICS:
        print(f"    {t.name:35s}  partitions={t.num_partitions}")
except TopicAlreadyExistsError:
    print("ℹ️   Topics already exist – skipping.")
except Exception as e:
    print(f"⚠️  {e}")
finally:
    admin.close()
