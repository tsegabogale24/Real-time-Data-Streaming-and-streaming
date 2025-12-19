# inspect_kafka_topic.py
from confluent_kafka import Consumer
import json

print("=== Inspecting Kafka Topic ===")

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'inspect-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})

consumer.subscribe(['sensor_data'])

print("Reading messages from 'sensor_data' topic...")
print("-" * 50)

message_count = 0
try:
    while message_count < 10:  # Read up to 10 messages
        msg = consumer.poll(1.0)
        
        if msg is None:
            continue
            
        if msg.error():
            print(f"Error: {msg.error()}")
            continue
        
        message_count += 1
        
        raw_value = msg.value()
        print(f"\nMessage #{message_count}:")
        print(f"  Partition: {msg.partition()}")
        print(f"  Offset: {msg.offset()}")
        print(f"  Raw bytes: {raw_value}")
        print(f"  Length: {len(raw_value)} bytes")
        
        # Try to decode
        try:
            decoded = raw_value.decode('utf-8')
            print(f"  Decoded: {decoded}")
            
            # Try to parse as JSON
            try:
                data = json.loads(decoded)
                print(f"   Valid JSON: {data}")
            except json.JSONDecodeError as e:
                print(f"   Invalid JSON: {e}")
                print(f"  First 100 chars: {decoded[:100]}")
                
        except UnicodeDecodeError as e:
            print(f"   Cannot decode as UTF-8: {e}")
            print(f"  Hex: {raw_value.hex()}")
            
except KeyboardInterrupt:
    print("\nStopped")
finally:
    consumer.close()

print(f"\n" + "="*50)
print(f"Total messages read: {message_count}")
