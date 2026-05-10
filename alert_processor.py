import json
from confluent_kafka import Consumer, Producer
from config import (
    BOOTSTRAP_SERVERS,
    BUILDING_SENSORS_TOPIC,
    TEMPERATURE_ALERTS_TOPIC,
    HUMIDITY_ALERTS_TOPIC,
)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": "alert_processor_group",
    "auto.offset.reset": "earliest",
})

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS
})

consumer.subscribe([BUILDING_SENSORS_TOPIC])

print("Processor started")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(msg.error())
            continue

        data = json.loads(msg.value().decode("utf-8"))

        print(f"Received: {data}")

        if data["temperature"] > 40:
            alert = {
                "sensor_id": data["sensor_id"],
                "temperature": data["temperature"],
                "timestamp": data["timestamp"],
                "message": "Temperature above 40C"
            }

            producer.produce(
                TEMPERATURE_ALERTS_TOPIC,
                value=json.dumps(alert)
            )

            producer.flush()

            print(f"Temperature alert sent: {alert}")

        if data["humidity"] > 80 or data["humidity"] < 20:
            alert = {
                "sensor_id": data["sensor_id"],
                "humidity": data["humidity"],
                "timestamp": data["timestamp"],
                "message": "Humidity outside range"
            }

            producer.produce(
                HUMIDITY_ALERTS_TOPIC,
                value=json.dumps(alert)
            )

            producer.flush()

            print(f"Humidity alert sent: {alert}")

except KeyboardInterrupt:
    print("Stopped")

finally:
    consumer.close()