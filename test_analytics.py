# test_analytics.py
from analytics import RealTimeAnalytics, InfluxDBReporter
import os
from dotenv import load_dotenv
import json
import time
from datetime import datetime, timezone

load_dotenv()

# Setup InfluxDB reporter
reporter = InfluxDBReporter(
    url="http://localhost:8086",
    token=os.getenv("INFLUXDB_TOKEN"),
    org=os.getenv("INFLUXDB_ORG"),
    bucket=os.getenv("INFLUXDB_BUCKET")
)

# Callback to write to InfluxDB
def report_to_influx(data):
    print(f"\n Writing analytics to InfluxDB...")
    print(f"Data for {len(data)} sensors")
    reporter.write_snapshot(data)
    print(" Data written to InfluxDB")

# Callback for alerts
def alert_handler(message):
    print(f" {message}")

# Create analytics engine
analytics = RealTimeAnalytics(
    window_seconds=60,
    report_interval=5,
    alert_cb=alert_handler,
    report_cb=report_to_influx
)

print("=== Real-time IoT Analytics Engine Test ===")
print("Simulating sensor data for 30 seconds...\n")

# Simulate some sensor data
sensors = ["living_room", "bedroom", "kitchen", "bathroom"]

for i in range(30):  # 30 seconds of data
    for sensor_id in sensors:
        # Generate realistic sensor data
        data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "temperature": 20 + (i % 10) + (0.5 if sensor_id == "kitchen" else 0),  # Kitchen is warmer
            "humidity": 45 + (i % 15),
            "power_usage": 100 + (i % 50) * 10,
            "door_status": "open" if i % 20 == 0 else "closed"
        }
        
        # Update analytics
        analytics.update(data)
    
    # Check for reports
    analytics.maybe_report()
    
    print(f"  Second {i+1}: Processed data for {len(sensors)} sensors")
    time.sleep(1)

print("\n" + "="*50)
print("Test complete!")
print("Check InfluxDB for 'sensor_stats' data:")
print("  Measurement: temperature, humidity, power_usage")
print("  Tags: sensor_id")
print("\nRun: python read_influx.py")
