from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'vehicle-location',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='smartfleet-test',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Waiting for vehicle messages...")

for message in consumer:
    print("Received:", message.value)