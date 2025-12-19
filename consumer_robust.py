# consumer_robust.py
try:
    from confluent_kafka import Consumer
except ImportError:
    raise ImportError("confluent_kafka not installed. Install with: pip install confluent-kafka")

import json
import os
from dotenv import load_dotenv
from analytics import RealTimeAnalytics, InfluxDBReporter

# Load environment variables
load_dotenv()

# Read Influx env vars (if present). If any are missing, we won't push to Influx.
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET")

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'sensor_data_group',
    'auto.offset.reset': 'latest'  # Start from latest to avoid old bad messages
}

def run_consumer():
    consumer_instance = Consumer(consumer_config)
    consumer_instance.subscribe(['sensor_data'])
    print(" Starting robust consumer...")
    print(f"   Kafka: localhost:9092")
    print(f"   Topic: sensor_data")
    print(f"   Group: sensor_data_group")

    # --- Setup analytics and optional InfluxDBReporter ---
    influx_reporter = None
    if INFLUXDB_TOKEN and INFLUXDB_ORG and INFLUXDB_BUCKET:
        try:
            influx_reporter = InfluxDBReporter(
                url="http://localhost:8086",
                token=INFLUXDB_TOKEN,
                org=INFLUXDB_ORG,
                bucket=INFLUXDB_BUCKET
            )
            print(" InfluxDB reporter configured.")
            print(f"   Org: {INFLUXDB_ORG}")
            print(f"   Bucket: {INFLUXDB_BUCKET}")
        except Exception as e:
            print(f" Failed to configure InfluxDB reporter: {e}")
            influx_reporter = None
    else:
        print("  InfluxDB not configured (missing env). Analytics will print to stdout only.")

    analytics = RealTimeAnalytics(window_seconds=60, report_interval=5)

    # Override report() to also push to InfluxDB when configured
    original_report = analytics.report
    
    def report_and_push():
        # First, call the original report to print to console
        original_report()
        
        # Then push to InfluxDB if configured
        if influx_reporter:
            snapshot = {sid: sw.snapshot() for sid, sw in analytics.sensors.items()}
            try:
                influx_reporter.write_snapshot(snapshot)
            except Exception as e:
                print(f" Failed to write snapshot to InfluxDB: {e}")

    analytics.report = report_and_push
    # ------------------------------------------------------

    print("\n Consumer ready. Listening for messages... (Press Ctrl+C to stop)\n")
    
    message_count = 0
    error_count = 0
    
    try:
        while True:
            msg = consumer_instance.poll(1.0)
            if msg is None:
                analytics.maybe_report()
                continue
                
            if msg.error():
                print(f" Consumer error: {msg.error()}")
                continue

            raw = msg.value()
            if raw is None:
                print(" Received tombstone or empty message")
                continue

            try:
                value = raw.decode('utf-8')
            except Exception as e:
                print(f" Failed to decode bytes -> str: {e}")
                error_count += 1
                continue

            try:
                data = json.loads(value)
                message_count += 1
                
                print(f" [{message_count}] {data['sensor_id']}: "
                      f"Temp: {data['temperature']}C, "
                      f"Humidity: {data['humidity']}%, "
                      f"Power: {data['power_usage']}W, "
                      f"Door: {data['door_status']}")
                
                analytics.update(data)
                analytics.maybe_report()
                
            except json.JSONDecodeError as e:
                print(f" Skipping invalid JSON (offset {msg.offset()}): {value[:50]}...")
                error_count += 1
                continue
            except KeyError as e:
                print(f" Missing field {e} in data: {data}")
                error_count += 1
                continue
            except Exception as e:
                print(f" Unexpected error: {e}")
                error_count += 1
                continue

    except KeyboardInterrupt:
        print(f"\n\n Consumer stopped.")
        print(f"   Total messages: {message_count}")
        print(f"   Errors skipped: {error_count}")
    finally:
        try:
            consumer_instance.close()
            if influx_reporter:
                influx_reporter.client.close()
        except Exception:
            pass

if __name__ == '__main__':
    run_consumer()
