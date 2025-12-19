# check_influx.py
from influxdb_client import InfluxDBClient
import os
from dotenv import load_dotenv

load_dotenv()

token = os.getenv("INFLUXDB_TOKEN")
org = os.getenv("INFLUXDB_ORG")
bucket = os.getenv("INFLUXDB_BUCKET")
url = os.getenv("INFLUXDB_URL", "http://localhost:8086")

print("=== InfluxDB Connection Check ===")
print(f"URL: {url}")
print(f"Token: {token[:20]}...")
print(f"Org from env: {org}")
print(f"Bucket from env: {bucket}")

try:
    client = InfluxDBClient(url=url, token=token)
    
    # Check health
    health = client.health()
    print(f"\n Health: {health.status}")
    
    # Get organizations
    orgs_api = client.organizations_api()
    organizations = orgs_api.find_organizations()
    print(f"\nAvailable Organizations ({len(organizations)}):")
    for o in organizations:
        print(f"  - {o.name} (ID: {o.id})")
    
    # Set the org if not set
    if org and not client.org:
        client.org = org
    
    # Get buckets
    buckets_api = client.buckets_api()
    buckets = buckets_api.find_buckets().buckets
    print(f"\nAvailable Buckets ({len(buckets)}):")
    for b in buckets:
        print(f"  - {b.name} (ID: {b.id})")
    
    # Try to query
    query_api = client.query_api()
    
    # Try with bucket name
    print("\nTrying query with bucket name...")
    try:
        query = f'from(bucket:"{bucket}") |> range(start: -5m) |> limit(n: 1)'
        result = query_api.query(query)
        print(f" Query successful! Found records.")
    except Exception as e:
        print(f" Query failed: {e}")
        
        # Try with first bucket
        if buckets:
            first_bucket = buckets[0].name
            print(f"\nTrying with first bucket: {first_bucket}")
            try:
                query = f'from(bucket:"{first_bucket}") |> range(start: -5m) |> limit(n: 1)'
                result = query_api.query(query)
                print(f" Query successful with {first_bucket}!")
            except Exception as e2:
                print(f" Still failed: {e2}")
    
    client.close()
    
except Exception as e:
    print(f"\n Connection failed: {type(e).__name__}: {e}")
    import traceback
    traceback.print_exc()
