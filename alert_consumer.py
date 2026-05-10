import json
from confluent_kafka import Consumer
from config import (
    BOOTSTRAP_SERVERS,
    TEMPERATURE_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": "alert_consumer_group",
    "auto.offset.reset": "earliest",
})

consumer.subscribe([
    TEMPERATURE_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
])

print("Waiting alerts...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(msg.error())
            continue

        data = json.loads(msg.value().decode("utf-8"))

        print(f"\nTOPIC: {msg.topic()}")
        print(data)

except KeyboardInterrupt:
    print("Stopped")

finally:
    consumer.close()