import asyncio
import os
from datetime import datetime, timezone
from typing import Dict, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from influxdb_client import InfluxDBClient
from dotenv import load_dotenv

# Load environment variables from .env if present
load_dotenv()

# InfluxDB configuration (used instead of Kafka for live data)
INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://localhost:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "my-org")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "iot")

# App + shared state ------------------------------------------------------------------
app = FastAPI(title="IoT Dashboard Backend (Influx-backed)", version="0.2.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:3000",
        "http://127.0.0.1:3000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ConnectionManager:
    """Tracks live WebSocket connections."""

    def __init__(self):
        self.connections: Set[WebSocket] = set()
        self.lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        async with self.lock:
            self.connections.add(websocket)

    async def disconnect(self, websocket: WebSocket):
        async with self.lock:
            if websocket in self.connections:
                self.connections.remove(websocket)

    async def broadcast(self, message: Dict):
        """Send a JSON message to all connected clients."""
        async with self.lock:
            dead = []
            for ws in list(self.connections):
                try:
                    await ws.send_json(message)
                except Exception:
                    dead.append(ws)
            for ws in dead:
                self.connections.discard(ws)


manager = ConnectionManager()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# InfluxDB client used for polling
influx_client: InfluxDBClient | None = None


def _build_snapshot_from_influx() -> Dict:
    """
    Poll InfluxDB for the latest aggregates per sensor.

    This reconstructs a structure similar to analytics.snapshot():
    {
        sensor_id: {
            "temperature": {...},
            "humidity": {...},
            "power_usage": {...},
            "door": {...},
        },
        ...
    }
    """
    global influx_client
    if influx_client is None:
        influx_client = InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)

    snapshot: Dict[str, Dict] = {}

    def ensure_sensor(sid: str):
        if sid not in snapshot:
            snapshot[sid] = {
                "temperature": None,
                "humidity": None,
                "power_usage": None,
                "door": None,
            }

    query_api = influx_client.query_api()

    # Helper to pull latest point per metric_type
    for metric in ("temperature", "humidity", "power_usage"):
        flux = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -10m)
  |> filter(fn: (r) => r["_measurement"] == "sensor_stats")
  |> filter(fn: (r) => r["metric_type"] == "{metric}")
  |> last()
'''
        try:
            tables = query_api.query(flux)
        except Exception as e:
            print(f"Failed to query Influx for metric '{metric}': {e}")
            continue

        # Each row is one field (avg, max, etc) for a sensor
        for table in tables:
            for record in table.records:
                sid = record["sensor_id"]
                field = record.get_field()
                value = record.get_value()
                if field not in {"avg", "max", "min", "median", "std", "count"}:
                    continue
                ensure_sensor(sid)
                if snapshot[sid][metric] is None:
                    snapshot[sid][metric] = {}
                snapshot[sid][metric][field] = float(value) if value is not None else None

    # Door stats (open_count, closed_count, open_duration_sec)
    flux_doors = f'''
from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: -10m)
  |> filter(fn: (r) => r["_measurement"] == "door_stats")
  |> last()
'''
    try:
        tables = query_api.query(flux_doors)
    except Exception as e:
        print(f"Failed to query Influx for door stats: {e}")
        tables = []

    for table in tables:
        for record in table.records:
            sid = record["sensor_id"]
            field = record.get_field()
            value = record.get_value()
            if field not in {"open_count", "closed_count", "open_duration_sec"}:
                continue
            ensure_sensor(sid)
            if snapshot[sid]["door"] is None:
                snapshot[sid]["door"] = {"counts": {}, "open_duration_sec": 0.0}
            if field == "open_duration_sec":
                snapshot[sid]["door"]["open_duration_sec"] = float(value) if value is not None else 0.0
            elif field == "open_count":
                snapshot[sid]["door"]["counts"]["open"] = float(value) if value is not None else 0.0
            elif field == "closed_count":
                snapshot[sid]["door"]["counts"]["closed"] = float(value) if value is not None else 0.0

    return snapshot


async def periodic_influx_poll():
    """Poll InfluxDB periodically and broadcast snapshots + synthetic live readings."""
    while True:
        await asyncio.sleep(5)
        snap = _build_snapshot_from_influx()

        # Broadcast aggregate snapshot
        await manager.broadcast(
            {
                "type": "snapshot",
                "timestamp": _utc_now(),
                "data": snap,
            }
        )

        # Also broadcast one synthetic "sensor_reading" per sensor
        now_ts = _utc_now()
        for sid, data in snap.items():
            reading = {
                "sensor_id": sid,
                "timestamp": now_ts,
                "temperature": (data.get("temperature") or {}).get("avg"),
                "humidity": (data.get("humidity") or {}).get("avg"),
                "power_usage": (data.get("power_usage") or {}).get("avg"),
                "door_status": "open",
            }
            door = data.get("door") or {}
            counts = door.get("counts") or {}
            if counts.get("closed", 0) >= counts.get("open", 0):
                reading["door_status"] = "closed"

            await manager.broadcast(
                {
                    "type": "sensor_reading",
                    "timestamp": now_ts,
                    "data": reading,
                }
            )


@app.on_event("startup")
async def on_startup():
    # Start periodic Influx polling task
    app.state.snapshot_task = asyncio.create_task(periodic_influx_poll())
    print("✅ Backend ready: WebSocket + InfluxDB polling running.")


@app.on_event("shutdown")
async def on_shutdown():
    # Stop periodic task
    snap_task: asyncio.Task = app.state.snapshot_task
    snap_task.cancel()
    try:
        await snap_task
    except Exception:
        pass

    global influx_client
    if influx_client is not None:
        influx_client.close()
        influx_client = None

    print("🛑 Backend shutting down.")


# HTTP endpoints ----------------------------------------------------------------------
@app.get("/health")
async def health():
    return {"status": "ok", "time": _utc_now()}


@app.get("/snapshot")
async def get_snapshot():
    """Return latest aggregates pulled from InfluxDB."""
    return {"generated_at": _utc_now(), "data": _build_snapshot_from_influx()}


@app.get("/")
async def root():
    return {"message": "IoT Dashboard backend running", "websocket": "/ws"}


# WebSocket endpoint ------------------------------------------------------------------
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        await websocket.send_json({"type": "hello", "message": "connected", "time": _utc_now()})
        while True:
            # Keep the connection alive; we don't expect client messages yet.
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print("WebSocket error:", e)
    finally:
        await manager.disconnect(websocket)


def run_dev():
    """Helper to run with `python websocket_server.py`."""
    import uvicorn

    uvicorn.run("websocket_server:app", host="0.0.0.0", port=8000, reload=True)


if __name__ == "__main__":
    run_dev()

