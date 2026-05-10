import json
import random
import time
from datetime import datetime
from confluent_kafka import Producer
from config import BOOTSTRAP_SERVERS, BUILDING_SENSORS_TOPIC

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS
})

sensor_id = random.randint(1000, 9999)

print(f"Sensor started: {sensor_id}")

while True:
    data = {
        "sensor_id": sensor_id,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "temperature": round(random.uniform(25, 45), 2),
        "humidity": round(random.uniform(15, 85), 2),
    }

    producer.produce(
        BUILDING_SENSORS_TOPIC,
        key=str(sensor_id),
        value=json.dumps(data)
    )

    producer.flush()

    print(f"Sent: {data}")

    time.sleep(3)