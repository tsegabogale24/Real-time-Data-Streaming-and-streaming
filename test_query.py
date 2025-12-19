# test_query.py
from influxdb_client import InfluxDBClient
import os
from dotenv import load_dotenv

load_dotenv()

token = os.getenv("INFLUXDB_TOKEN")
org = os.getenv("INFLUXDB_ORG")
bucket = os.getenv("INFLUXDB_BUCKET")
url = os.getenv("INFLUXDB_URL", "http://localhost:8086")

print(f"Testing query for bucket: {bucket}")
print(f"Org: {org}")

client = InfluxDBClient(url=url, token=token, org=org)
query_api = client.query_api()

# Try exact same query that fails in CLI
query = 'from(bucket:"mybucket") |> range(start: -1h)'
print(f"\nExecuting query: {query}")

try:
    result = query_api.query(query)
    print(f" Python query successful!")
    
    # Count records
    count = 0
    for table in result:
        for record in table.records:
            count += 1
    print(f"Found {count} records")
    
    # Show first few records
    if count > 0:
        print("\nFirst few records:")
        table_count = 0
        for table in result:
            if table_count >= 3:  # Limit output
                break
            for record in table.records:
                if table_count >= 3:
                    break
                print(f"  {record.get_time()}: {record.get_measurement()} {record.get_field()}={record.get_value()}")
                table_count += 1
    
except Exception as e:
    print(f" Python query failed: {e}")
    import traceback
    traceback.print_exc()

client.close()

# Also test the CLI command format
print("\n" + "="*50)
print("CLI command to try:")
print(f'docker exec -it influxdb influx query --org {org} --token {token[:20]}... \'from(bucket:"{bucket}") |> range(start: -1h)\'')
