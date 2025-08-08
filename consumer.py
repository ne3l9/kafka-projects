# consumer.py
from kafka import KafkaConsumer
import json

def ai_diagnose(fault):
    if fault['temp'] > 90:
        return "Cooling system may be failing. Suggest engineer inspection."
    else:
        return "Temperature within acceptable range."

consumer = KafkaConsumer(
    'fault-events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Listening for fault events...")
for message in consumer:
    fault = message.value
    print(f"Received fault from {fault['machine_id']}: temp={fault['temp']}")
    diagnosis = ai_diagnose(fault)
    print("🤖 AI Diagnosis:", diagnosis)
