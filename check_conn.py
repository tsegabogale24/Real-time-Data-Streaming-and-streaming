# live_influx_stream.py
from influxdb_client import InfluxDBClient
from datetime import datetime, timezone
import time
import os
from dotenv import load_dotenv

# Load .env
load_dotenv()

INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET")

client = InfluxDBClient(url="http://localhost:8086", token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)
query_api = client.query_api()

# Keep track of the last timestamp seen
last_ts = 0

print(f"📡 Streaming data from bucket '{INFLUXDB_BUCKET}'... (Ctrl+C to stop)")

try:
    while True:
        query = f'''
        from(bucket: "{INFLUXDB_BUCKET}")
          |> range(start: -10m)
          |> sort(columns: ["_time"])
        '''
        tables = query_api.query(query)

        for table in tables:
            for record in table.records:
                ts = record.get_time().timestamp()
                if ts > last_ts:
                    last_ts = ts
                    print(f"[{record.get_time()}] {record.get_measurement()} | "
                          f"{record.values.get('_field')} = {record.get_value()} | "
                          f"sensor_id={record.values.get('sensor_id')} | "
                          f"metric_type={record.values.get('metric_type')}")
        time.sleep(3)  # poll every 3 seconds

except KeyboardInterrupt:
    print("\n🛑 Stopped streaming.")
finally:
    client.close()
