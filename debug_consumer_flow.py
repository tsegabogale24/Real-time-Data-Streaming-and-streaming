# debug_consumer_flow.py
import json
from confluent_kafka import Consumer
from analytics import RealTimeAnalytics
import os
from dotenv import load_dotenv

load_dotenv()

print("=== Debugging Consumer Flow ===")

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'debug_group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe(['sensor_data'])

analytics = RealTimeAnalytics(window_seconds=60, report_interval=5)

# Override report to see what's being generated
def debug_report():
    print("\n" + "="*60)
    print("DEBUG: Analytics report snapshot")
    
    # Get the snapshot
    snapshot = {sid: sw.snapshot() for sid, sw in analytics.sensors.items()}
    
    print(f"Number of sensors: {len(snapshot)}")
    
    for sensor_id, data in snapshot.items():
        print(f"\nSensor: {sensor_id}")
        for metric, values in data.items():
            if values:
                print(f"  {metric}: {values}")
    
    print("\nChecking InfluxDB write compatibility...")
    print("InfluxDBReporter expects:")
    print("  - temperature dict with: avg, max, min")
    print("  - humidity dict with: avg, max, min")
    print("  - power_usage dict with: avg, max, min")
    
    return snapshot

# Replace analytics.report with debug version
analytics.report = debug_report

print("\nListening for messages... Press Ctrl+C after a few messages\n")

message_count = 0
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            analytics.maybe_report()
            continue
        
        if msg.error():
            continue
        
        try:
            data = json.loads(msg.value().decode('utf-8'))
            message_count += 1
            print(f"\n Message #{message_count}: {data['sensor_id']}")
            print(f"  Temp: {data['temperature']}C")
            print(f"  Humidity: {data['humidity']}%")
            print(f"  Power: {data['power_usage']}W")
            print(f"  Door: {data['door_status']}")
            
            analytics.update(data)
            
            # Force report after 5 messages
            if message_count % 5 == 0:
                analytics.report()
                
        except Exception as e:
            print(f"Error processing message: {e}")
            
except KeyboardInterrupt:
    print(f"\n\nProcessed {message_count} messages")
    print("Final analytics state:")
    analytics.report()
finally:
    consumer.close()
