import random
import json
from datetime import datetime,timezone
import time 


try:
    # keep the existing usage `producer.Producer(...)` working
    import confluent_kafka as producer
except ImportError:
    raise ImportError("confluent_kafka not installed. Install with: pip install confluent-kafka")

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer_instance = producer.Producer(producer_config)


SENSORS = ["living_room", "kitchen", "bedroom", "garage"]

def generate_data():
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "sensor_id": random.choice(SENSORS),
        "temperature": round(random.uniform(18, 35), 2),
        "humidity": round(random.uniform(30, 90), 2),
        "power_usage": round(random.uniform(50, 500), 2),   # Watts
        "door_status": random.choice(["open", "closed"])
    }
def main_loop():
    try:
        while True:
            data = generate_data()
            value = json.dumps(data)
            try:
                producer_instance.produce(topic="sensor_data", value=value.encode('utf-8'))
            except Exception as e:
                print("Produce error:", e)
            producer_instance.poll(0)

            print("Sent:", data)
            time.sleep(1)  # send every 1 second
    except KeyboardInterrupt:
        print("Interrupted, flushing producer...")
        try:
            producer_instance.flush(timeout=5)
        except Exception:
            pass


if __name__ == '__main__':
    main_loop()