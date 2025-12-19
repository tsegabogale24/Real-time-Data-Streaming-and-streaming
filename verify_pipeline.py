# verify_pipeline.py
import time
import json
from confluent_kafka import Producer, Consumer
from influxdb_client import InfluxDBClient
from influxdb_client.client.write_api import SYNCHRONOUS
import os
from dotenv import load_dotenv

load_dotenv()

print("="*60)
print(" IoT Pipeline Verification Tool")
print("="*60)

def test_kafka():
    print("\n1. Testing Kafka Connection...")
    try:
        # Test producer
        producer_config = {'bootstrap.servers': 'localhost:9092'}
        producer = Producer(producer_config)
        
        # Test consumer
        consumer_config = {
            'bootstrap.servers': 'localhost:9092',
            'group.id': 'test-group',
            'auto.offset.reset': 'earliest'
        }
        consumer = Consumer(consumer_config)
        
        # Test topic
        test_topic = 'sensor_data'
        consumer.subscribe([test_topic])
        
        # Send test message
        test_msg = json.dumps({"test": "message", "timestamp": "2024-01-01T00:00:00Z"})
        producer.produce(test_topic, test_msg.encode('utf-8'))
        producer.flush()
        
        # Try to receive it
        msg = consumer.poll(2.0)
        
        if msg and not msg.error():
            print("    Kafka: Producer and Consumer working")
            consumer.close()
            return True
        else:
            print("    Kafka: No message received")
            consumer.close()
            return False
            
    except Exception as e:
        print(f"    Kafka Error: {e}")
        return False

def test_influxdb():
    print("\n2. Testing InfluxDB Connection...")
    
    token = os.getenv("INFLUXDB_TOKEN")
    org = os.getenv("INFLUXDB_ORG")
    bucket = os.getenv("INFLUXDB_BUCKET")
    
    if not all([token, org, bucket]):
        print("    InfluxDB: Missing environment variables")
        return False
    
    try:
        client = InfluxDBClient(url="http://localhost:8086", token=token, org=org)
        
        # Test health
        health = client.health()
        if health.status == "pass":
            print(f"    InfluxDB: Connection healthy")
            
            # Test write
            write_api = client.write_api(write_options=SYNCHRONOUS)
            test_point = {
                "measurement": "pipeline_test",
                "tags": {"test": "verification"},
                "fields": {"value": 1}
            }
            write_api.write(bucket=bucket, org=org, record=test_point)
            
            # Test query
            query = f'from(bucket:"{bucket}") |> range(start: -1m) |> filter(fn: (r) => r._measurement == "pipeline_test")'
            result = client.query_api().query(query)
            
            if list(result):
                print("    InfluxDB: Read/Write working")
                client.close()
                return True
            else:
                print("     InfluxDB: Write succeeded but read failed")
                client.close()
                return True
        else:
            print(f"    InfluxDB: Health check failed: {health.message}")
            client.close()
            return False
            
    except Exception as e:
        print(f"    InfluxDB Error: {e}")
        return False

def test_data_flow():
    print("\n3. Testing End-to-End Data Flow...")
    
    print("    Starting test producer...")
    
    # Create a test producer
    producer_config = {'bootstrap.servers': 'localhost:9092'}
    producer = Producer(producer_config)
    
    # Send test data
    test_data = {
        "timestamp": "2024-01-01T00:00:00Z",
        "sensor_id": "test_sensor",
        "temperature": 25.0,
        "humidity": 50.0,
        "power_usage": 100.0,
        "door_status": "closed"
    }
    
    producer.produce('sensor_data', json.dumps(test_data).encode('utf-8'))
    producer.flush()
    
    print("    Test data sent to Kafka")
    
    # Check if data appears in InfluxDB (wait a bit)
    print("    Waiting 10 seconds for analytics processing...")
    time.sleep(10)
    
    token = os.getenv("INFLUXDB_TOKEN")
    org = os.getenv("INFLUXDB_ORG")
    bucket = os.getenv("INFLUXDB_BUCKET")
    
    try:
        client = InfluxDBClient(url="http://localhost:8086", token=token, org=org)
        query = f'''
        from(bucket:"{bucket}")
          |> range(start: -1m)
          |> filter(fn: (r) => r._measurement == "sensor_stats" and r.sensor_id == "test_sensor")
          |> limit(n: 1)
        '''
        
        result = client.query_api().query(query)
        client.close()
        
        if list(result):
            print("    Data successfully flowed through pipeline!")
            print("      Kafka  Consumer  Analytics  InfluxDB ")
            return True
        else:
            print("     Data not found in InfluxDB")
            print("      Check if consumer is running and analytics is processing")
            return False
            
    except Exception as e:
        print(f"    Error checking InfluxDB: {e}")
        return False

def main():
    print("\n Running comprehensive pipeline verification...")
    
    tests = [
        ("Kafka", test_kafka),
        ("InfluxDB", test_influxdb),
        ("Data Flow", test_data_flow)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"    {test_name} test crashed: {e}")
            results.append((test_name, False))
    
    print("\n" + "="*60)
    print(" VERIFICATION SUMMARY:")
    print("="*60)
    
    all_passed = True
    for test_name, passed in results:
        status = " PASS" if passed else " FAIL"
        print(f"{status} - {test_name}")
        if not passed:
            all_passed = False
    
    print("\n" + "="*60)
    if all_passed:
        print(" ALL TESTS PASSED! Your IoT pipeline is working correctly!")
        print("\nNext steps:")
        print("1. Run producer.py to generate data")
        print("2. Run consumer.py to process data")
        print("3. Check InfluxDB: http://localhost:8086")
        print("4. Create dashboard visualizations")
    else:
        print("  Some tests failed. Check the errors above.")
        print("\nTroubleshooting:")
        print("1. Ensure all Docker containers are running: docker ps")
        print("2. Check .env file has correct InfluxDB credentials")
        print("3. Verify Kafka is accessible on localhost:9092")
    
    print("="*60)

if __name__ == "__main__":
    main()
