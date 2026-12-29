# SmartFleet - Kafka-Based Smart Transportation System

## Overview
SmartFleet is a real-time smart transportation monitoring system developed using Python, Apache Kafka, and Flask.

The system simulates vehicle movements and streams real-time location and speed data through Kafka.

## Features
- Real-time vehicle tracking
- Simulation of three vehicles
- Vehicle speed monitoring
- Speed alert detection
- Kafka Producer and Consumer
- Real-time web dashboard

## Technologies
- Python
- Apache Kafka
- Flask
- HTML, CSS, JavaScript
- Docker

## Project Structure
- app.py: Flask dashboard
- vehicle_simulator.py: Vehicle movement simulation
- producer_test.py: Kafka producer test
- consumer_test.py: Kafka consumer test
- speed_alert.py: Speed alert processing
- templates/: Dashboard interface
- requirements.txt: Project dependencies

## How to Run
1. Start Docker Desktop.
2. Start the Kafka container.
3. Install dependencies:
   pip install -r requirements.txt
4. Run the dashboard:
   python app.py
5. Run the simulator in another terminal:
   python vehicle_simulator.py
6. Open http://127.0.0.1:5000

## Author
- Melika Zali
- Hasti Abdinejad