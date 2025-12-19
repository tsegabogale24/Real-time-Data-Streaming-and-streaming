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
    'auto.offset.reset': 'earliest'
}

def run_consumer():
    consumer_instance = Consumer(consumer_config)
    consumer_instance.subscribe(['sensor_data'])
    print("Starting consumer...")

    # --- Setup analytics and optional InfluxDBReporter ---
    influx_reporter = None
    
    # Check if InfluxDB is configured
    if INFLUXDB_TOKEN and INFLUXDB_ORG and INFLUXDB_BUCKET:
        try:
            influx_reporter = InfluxDBReporter(
                url="http://localhost:8086",
                token=INFLUXDB_TOKEN,
                org=INFLUXDB_ORG,
                bucket=INFLUXDB_BUCKET
            )
            print("✅ InfluxDB reporter configured.")
        except Exception as e:
            print("❌ Failed to configure InfluxDB reporter:", e)
            influx_reporter = None
    else:
        print("⚠️  InfluxDB not configured (missing env vars). Analytics will print to stdout only.")
        print(f"   INFLUXDB_TOKEN: {'Set' if INFLUXDB_TOKEN else 'Not set'}")
        print(f"   INFLUXDB_ORG: {'Set' if INFLUXDB_ORG else 'Not set'}")
        print(f"   INFLUXDB_BUCKET: {'Set' if INFLUXDB_BUCKET else 'Not set'}")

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
                print("❌ Failed to write snapshot to InfluxDB:", e)

    analytics.report = report_and_push
    # ------------------------------------------------------

    print("\n📡 Consumer ready. Listening for messages... (Press Ctrl+C to stop)\n")
    
    try:
        while True:
            msg = consumer_instance.poll(1.0)
            if msg is None:
                analytics.maybe_report()
                continue
                
            if msg.error():
                print("Consumer error: {}".format(msg.error()))
                continue

            raw = msg.value()
            if raw is None:
                print("Received tombstone or empty message")
                continue

            try:
                value = raw.decode('utf-8')
            except Exception as e:
                print("Failed to decode bytes -> str:", e, "raw repr:", repr(raw))
                continue

            try:
                data = json.loads(value)
                print(f"📥 Received: {data['sensor_id']} - "
                      f"Temp: {data['temperature']}°C, "
                      f"Humidity: {data['humidity']}%, "
                      f"Power: {data['power_usage']}W")
                
                analytics.update(data)
                analytics.maybe_report()
                
            except json.JSONDecodeError as e:
                print("Failed to parse JSON:", e, "raw string:", value)
            except KeyError as e:
                print(f"Missing expected field {e} in data:", data)
            except Exception as e:
                print("Unexpected error parsing message:", e, "raw string:", value)

    except KeyboardInterrupt:
        print("\n\n🛑 Interrupted, closing consumer...")
    finally:
        try:
            consumer_instance.close()
            if influx_reporter:
                influx_reporter.client.close()
        except Exception:
            pass

if __name__ == '__main__':
    run_consumer()