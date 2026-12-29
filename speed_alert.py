from kafka import KafkaConsumer
import json

SPEED_LIMIT = 80

consumer = KafkaConsumer(
    'vehicle-location',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    enable_auto_commit=True,
    group_id='speed-alert-service',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Speed Alert Service started...")
print(f"Speed limit: {SPEED_LIMIT} km/h")

try:
    for message in consumer:
        vehicle = message.value

        vehicle_id = vehicle['vehicle_id']
        speed = vehicle['speed']

        if speed > SPEED_LIMIT:
            print(
                f"WARNING! {vehicle_id} "
                f"is speeding: {speed} km/h"
            )
        else:
            print(
                f"OK: {vehicle_id} "
                f"speed is {speed} km/h"
            )

except KeyboardInterrupt:
    print("\nSpeed Alert Service stopped.")

finally:
    consumer.close()