from influxdb_client import InfluxDBClient
from influxdb_client.rest import ApiException
import os
import sys
import json
from dotenv import load_dotenv

# Load .env from project root so INFLUXDB_* variables are available
loaded = load_dotenv()
if loaded:
  print("Loaded .env file")
else:
  print("No .env file loaded")

def _mask_secret(s: str, head: int = 4, tail: int = 4) -> str:
  if not s:
    return "(not set)"
  s = str(s)
  if len(s) <= head + tail:
    return s[0] + "..." + s[-1]
  return f"{s[:head]}...{s[-tail:]}"

# Print masked env values so user can confirm presence without exposing secrets
print("Detected env:")
print("  INFLUXDB_TOKEN:", _mask_secret(os.getenv('INFLUXDB_TOKEN')))
print("  INFLUXDB_ORG:", _mask_secret(os.getenv('INFLUXDB_ORG')))
print("  INFLUXDB_BUCKET:", _mask_secret(os.getenv('INFLUXDB_BUCKET')))

token = os.getenv("INFLUXDB_TOKEN")
org = os.getenv("INFLUXDB_ORG")
bucket = os.getenv("INFLUXDB_BUCKET")

if not token or not org or not bucket:
  print("Missing Influx configuration. Ensure INFLUXDB_TOKEN, INFLUXDB_ORG and INFLUXDB_BUCKET are set in your environment or .env file.")
  print(f"INFLUXDB_TOKEN set: {bool(token)}, INFLUXDB_ORG set: {bool(org)}, INFLUXDB_BUCKET set: {bool(bucket)}")
  sys.exit(1)

client = InfluxDBClient(
  url="http://localhost:8086",
  token=token,
  org=org
)

query_api = client.query_api()

query = f'''
from(bucket: "{bucket}")
  |> range(start: -5m)
  |> filter(fn: (r) => r._measurement == "sensor_stats")
'''

try:
  tables = query_api.query(query)
except ApiException as e:
  # Provide a clearer error message when auth fails
  if e.status == 401:
    print("InfluxDB returned 401 Unauthorized. Check that your INFLUXDB_TOKEN is valid and has permission to query the specified org/bucket.")
    print("INFLUXDB_TOKEN set:", bool(token))
    print("INFLUXDB_ORG:", org)
    print("INFLUXDB_BUCKET:", bucket)
    print("If you are running Influx locally (docker), open http://localhost:8086 and verify the token/org or create a new token with the required permissions.")
  else:
    print("InfluxDB query failed:", e)
  raise

for table in tables:
  for row in table.records:
    print(row.values)