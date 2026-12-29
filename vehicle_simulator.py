from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

vehicles = [
    {"vehicle_id": "car-01", "lat": 35.700, "lon": 51.400},
    {"vehicle_id": "car-02", "lat": 35.710, "lon": 51.410},
    {"vehicle_id": "car-03", "lat": 35.720, "lon": 51.420}
]

print("SmartFleet simulation started...")

try:
    while True:
        for car in vehicles:
            car["lat"] += random.uniform(-0.001, 0.001)
            car["lon"] += random.uniform(-0.001, 0.001)

            speed = random.randint(30, 110)

            message = {
                "vehicle_id": car["vehicle_id"],
                "latitude": round(car["lat"], 6),
                "longitude": round(car["lon"], 6),
                "speed": speed,
                "status": "moving"
            }

            producer.send("vehicle-location", message)

            print("Sent:", message)

        producer.flush()
        time.sleep(2)

except KeyboardInterrupt:
    print("\nSimulation stopped.")

finally:
    producer.close()