from confluent_kafka.admin import AdminClient, NewTopic
from config import (
    BOOTSTRAP_SERVERS,
    USER_PREFIX,
    BUILDING_SENSORS_TOPIC,
    TEMPERATURE_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
)

admin_client = AdminClient({
    "bootstrap.servers": BOOTSTRAP_SERVERS
})

topics = [
    NewTopic(BUILDING_SENSORS_TOPIC, num_partitions=1, replication_factor=1),
    NewTopic(TEMPERATURE_ALERTS_TOPIC, num_partitions=1, replication_factor=1),
    NewTopic(HUMIDITY_ALERTS_TOPIC, num_partitions=1, replication_factor=1),
]

result = admin_client.create_topics(topics)

for topic, future in result.items():
    try:
        future.result()
        print(f"Topic created: {topic}")
    except Exception as e:
        print(f"Error or exists: {topic}: {e}")

print("\nMy topics:")
[print(topic) for topic in admin_client.list_topics().topics if USER_PREFIX in topic]