# goit-de-hw-05

## Apache Kafka Homework

This project simulates an IoT monitoring system using Apache Kafka and Python.

### Topics

- sergiy_building_sensors
- sergiy_temperature_alerts
- sergiy_humidity_alerts

### Project structure

- create_topics.py - creates Kafka topics
- sensor_producer.py - generates sensor data
- alert_processor.py - processes sensor data and creates alerts
- alert_consumer.py - reads alert topics

### Technologies

- Python
- Apache Kafka
- confluent-kafka

### How to run

Start Kafka server first.

Create topics:

```bash
python create_topics.py