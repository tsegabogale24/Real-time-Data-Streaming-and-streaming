# test_simple_consumer.py
from confluent_kafka import Consumer
import json
import os
from dotenv import load_dotenv

load_dotenv()
print('Testing consumer connection...')

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'debug-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe(['sensor_data'])
print('Subscribed to sensor_data topic')

# Get some messages
for i in range(5):
    msg = consumer.poll(2.0)
    if msg is None:
        print(f'Attempt {i+1}: No message received')
    elif msg.error():
        print(f'Error: {msg.error()}')
    else:
        data = json.loads(msg.value().decode('utf-8'))
        print(f'Received: {data["sensor_id"]} - Temp: {data["temperature"]}C')

consumer.close()
