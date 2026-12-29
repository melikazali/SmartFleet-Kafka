
from flask import Flask, jsonify, render_template
from kafka import KafkaConsumer
import threading
import json
from datetime import datetime
import subprocess

app = Flask(__name__)

vehicles = {}
alerts = []

SPEED_LIMIT = 80


def consume_messages():
    consumer = KafkaConsumer(
        'vehicle-location',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='dashboard-service',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    print("Dashboard connected to Kafka!")

    for message in consumer:
        vehicle = message.value

        vehicle_id = vehicle['vehicle_id']

        vehicle['overspeed'] = vehicle['speed'] > SPEED_LIMIT

        vehicles[vehicle_id] = vehicle

        if vehicle['overspeed']:
            alert = {
                "vehicle_id": vehicle_id,
                "speed": vehicle['speed'],
                "time": datetime.now().strftime("%H:%M:%S")
            }

            alerts.insert(0, alert)

            if len(alerts) > 20:
                alerts.pop()


@app.route('/')
def home():
    return render_template('index.html')


@app.route('/api/vehicles')
def get_vehicles():
    return jsonify(list(vehicles.values()))


@app.route('/api/alerts')
def get_alerts():
    return jsonify(alerts)


@app.route('/api/kafka-stats')
def get_kafka_stats():
    try:
        # Get Consumer Groups
        groups_result = subprocess.run(
            [
                'docker', 'exec', 'smartfleet-kafka',
                '/opt/kafka/bin/kafka-consumer-groups.sh',
                '--bootstrap-server', 'localhost:9092',
                '--list'
            ],
            capture_output=True,
            text=True,
            timeout=10
        )

        groups = groups_result.stdout.strip().splitlines()

        # Get Dashboard Consumer Lag
        lag_result = subprocess.run(
            [
                'docker', 'exec', 'smartfleet-kafka',
                '/opt/kafka/bin/kafka-consumer-groups.sh',
                '--bootstrap-server', 'localhost:9092',
                '--describe',
                '--group', 'dashboard-service'
            ],
            capture_output=True,
            text=True,
            timeout=10
        )

        dashboard_lag = 0

        for line in lag_result.stdout.splitlines():
            columns = line.split()

            if len(columns) >= 6 and columns[0] == 'dashboard-service':
                dashboard_lag += int(columns[5])

        if groups_result.returncode != 0 or lag_result.returncode != 0:
            raise Exception("Could not read Kafka monitoring data")

        return jsonify({
            "kafka_status": "Connected",
            "consumer_groups": groups,
            "group_count": len(groups),
            "dashboard_lag": dashboard_lag
        })

    except Exception as error:
        return jsonify({
            "kafka_status": "Error",
            "error": str(error)
        }), 500


if __name__ == '__main__':

    thread = threading.Thread(
        target=consume_messages,
        daemon=True
    )

    thread.start()

    app.run(debug=True, use_reloader=False)
