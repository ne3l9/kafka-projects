# producer.py
from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

event = {
    "machine_id": "M-404",
    "temp": 95.6,
    "status": "overheat"
}

print("Sending temperature event...")
producer.send('fault-events', event)
producer.flush()
