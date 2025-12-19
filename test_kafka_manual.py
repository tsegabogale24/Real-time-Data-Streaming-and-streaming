# test_kafka_manual.py
from confluent_kafka import Producer, Consumer, KafkaException
import json
import time

print("=== Manual Kafka Test ===")

# Test producer
print("\n1. Testing Producer...")
producer_config = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(producer_config)

# Test if we can connect
try:
    # Try to get metadata
    metadata = producer.list_topics(timeout=5)
    print(f" Connected to Kafka")
    print(f"   Brokers: {len(metadata.brokers)}")
    print(f"   Topics: {len(metadata.topics)}")
    
    for topic_name, topic in metadata.topics.items():
        print(f"   - {topic_name}: {len(topic.partitions)} partitions")
except Exception as e:
    print(f" Failed to connect to Kafka: {e}")
    print("   Make sure Kafka is running: docker ps | findstr kafka")

# Test creating and reading from a topic
print("\n2. Testing Topic Creation and Consumption...")
test_topic = "test_topic_verification"

# Send a test message
test_message = {"test": "verification", "timestamp": "2024-01-01T00:00:00Z"}
producer.produce(test_topic, json.dumps(test_message).encode('utf-8'))
producer.flush()
print(f" Sent test message to topic '{test_topic}'")

# Try to consume it
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'test-verification-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe([test_topic])

print("   Waiting for message...")
start_time = time.time()
timeout = 5  # seconds

while time.time() - start_time < timeout:
    msg = consumer.poll(1.0)
    if msg is not None:
        if msg.error():
            print(f" Consumer error: {msg.error()}")
        else:
            print(f" Received message: {msg.value().decode('utf-8')}")
            break
    print("   .", end="", flush=True)

if time.time() - start_time >= timeout:
    print(f"\n Timeout: No message received after {timeout} seconds")

consumer.close()
producer.flush()

print("\n" + "="*50)
print("Kafka Test Complete")
