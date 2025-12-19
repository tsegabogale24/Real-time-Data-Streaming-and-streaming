import time
from collections import deque, defaultdict
from datetime import datetime, timezone
import threading
import statistics
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

class SensorWindow:
    """Manages a sliding window of sensor data for a single sensor."""
    def __init__(self, window_seconds=60):
        self.window = window_seconds
        self.temps = deque()  # (ts, value)
        self.hums = deque()
        self.powers = deque()
        self.door_statuses = deque()  # (ts, status)
        self.lock = threading.Lock()

    def _prune(self, dq, now_ts):
        while dq and (now_ts - dq[0][0]) > self.window:
            dq.popleft()

    def update(self, ts: float, temp: float, hum: float, power: float, door_status: str):
        with self.lock:
            self.temps.append((ts, temp))
            self.hums.append((ts, hum))
            self.powers.append((ts, power))
            self.door_statuses.append((ts, door_status))

            # prune old entries
            self._prune(self.temps, ts)
            self._prune(self.hums, ts)
            self._prune(self.powers, ts)
            self._prune(self.door_statuses, ts)

    def _stats_from(self, dq):
        if not dq:
            return None
        vals = [v for (_, v) in dq]
        return {
            'count': len(vals),
            'avg': sum(vals)/len(vals),
            'median': statistics.median(vals),
            'min': min(vals),
            'max': max(vals),
            'std': statistics.stdev(vals) if len(vals) > 1 else 0
        }

    def door_summary(self):
        """Returns count of each door status and duration of open periods"""
        status_count = defaultdict(int)
        open_duration = 0
        last_open_ts = None

        for ts, status in self.door_statuses:
            status_count[status] += 1
            if status == 'open':
                if last_open_ts is None:
                    last_open_ts = ts
            else:
                if last_open_ts:
                    open_duration += ts - last_open_ts
                    last_open_ts = None
        # if still open at the end
        if last_open_ts:
            open_duration += self.door_statuses[-1][0] - last_open_ts
        return {
            'counts': dict(status_count),
            'open_duration_sec': round(open_duration, 2)
        }

    def snapshot(self):
        with self.lock:
            return {
                'temperature': self._stats_from(self.temps),
                'humidity': self._stats_from(self.hums),
                'power_usage': self._stats_from(self.powers),
                'door': self.door_summary()
            }


class RealTimeAnalytics:
    """Real-time analytics engine for all sensors."""
    def __init__(self, window_seconds=60, report_interval=5, alert_cb=None, report_cb=None):
        self.window_seconds = window_seconds
        self.report_interval = report_interval
        self.sensors = defaultdict(lambda: SensorWindow(window_seconds))
        self.last_report = time.time()
        self.alert_cb = alert_cb
        self.report_cb = report_cb
        self.lock = threading.Lock()

    @staticmethod
    def _parse_ts(ts_str: str) -> float:
        try:
            dt = datetime.fromisoformat(ts_str)
        except Exception:
            dt = datetime.now(timezone.utc)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()

    def update(self, data: dict):
        try:
            ts = self._parse_ts(data.get('timestamp', ''))
            sid = data.get('sensor_id', 'unknown')
            temp = float(data.get('temperature', 0))
            hum = float(data.get('humidity', 0))
            power = float(data.get('power_usage', 0))
            door = data.get('door_status', 'unknown')
        except Exception:
            return

        with self.lock:
            self.sensors[sid].update(ts, temp, hum, power, door)
            self._check_alerts(sid)

    def _check_alerts(self, sid):
        snap = self.sensors[sid].snapshot()
        alerts = []

        if snap['temperature'] and snap['temperature']['max'] > 40:
            alerts.append(f"High temperature on {sid}: {snap['temperature']['max']:.2f}C")
        if snap['power_usage'] and snap['power_usage']['max'] > 1000:
            alerts.append(f"High power usage on {sid}: {snap['power_usage']['max']:.2f}W")
        if snap['door']['open_duration_sec'] > 30:
            alerts.append(f"Door open too long on {sid}: {snap['door']['open_duration_sec']}s")

        for alert in alerts:
            self._emit_alert(alert, sid, snap)

    def _emit_alert(self, message: str, sid: str, snapshot: dict):
        text = f"ALERT: {message} | snapshot={snapshot}"
        if self.alert_cb:
            try:
                self.alert_cb(text)
            except Exception:
                pass
        else:
            print(text)

    def report(self):
        with self.lock:
            now_iso = datetime.now(timezone.utc).isoformat()
            report_data = {}
            for sid, win in self.sensors.items():
                report_data[sid] = win.snapshot()
            if self.report_cb:
                try:
                    self.report_cb(report_data)
                except Exception:
                    pass
            else:
                print(f"\n=== Analytics report (last {self.window_seconds}s) @ {now_iso} ===")
                for sid, snap in report_data.items():
                    print(f"- sensor: {sid}")
                    for k, v in snap.items():
                        print(f"    {k}: {v}")
                print("=== end report ===\n")
            self.last_report = time.time()

    def maybe_report(self):
        if (time.time() - self.last_report) >= self.report_interval:
            self.report()

    def snapshot(self):
        """Return a copy of the current analytics snapshot for all sensors."""
        with self.lock:
            return {sid: win.snapshot() for sid, win in self.sensors.items()}

            
class InfluxDBReporter:
    def __init__(self, url="http://localhost:8086", token="", org="my-org", bucket="iot"):
        self.client = InfluxDBClient(url=url, token=token, org=org)
        self.write_api = self.client.write_api(write_options=SYNCHRONOUS)
        self.bucket = bucket
        self.org = org

    def _ensure_float(self, value):
        """Convert numeric types to float (prevents InfluxDB field type conflicts)."""
        if value is None:
            return None
        try:
            return float(value)
        except Exception:
            return None

    def write_snapshot(self, snapshot):
        points = []

        for sensor_id, data in snapshot.items():

            temp = data["temperature"]
            if temp:
                points.append(
                    Point("sensor_stats")
                    .tag("sensor_id", sensor_id)
                    .tag("metric_type", "temperature")
                    .field("avg", self._ensure_float(temp["avg"]))
                    .field("max", self._ensure_float(temp["max"]))
                    .field("min", self._ensure_float(temp["min"]))
                    .field("count", float(temp["count"]))
                    .field("median", self._ensure_float(temp["median"]))
                    .field("std", self._ensure_float(temp["std"]))
                )

            hum = data["humidity"]
            if hum:
                points.append(
                    Point("sensor_stats")
                    .tag("sensor_id", sensor_id)
                    .tag("metric_type", "humidity")
                    .field("avg", self._ensure_float(hum["avg"]))
                    .field("max", self._ensure_float(hum["max"]))
                    .field("min", self._ensure_float(hum["min"]))
                    .field("count", float(hum["count"]))
                    .field("median", self._ensure_float(hum["median"]))
                    .field("std", self._ensure_float(hum["std"]))
                )

            powu = data["power_usage"]
            if powu:
                points.append(
                    Point("sensor_stats")
                    .tag("sensor_id", sensor_id)
                    .tag("metric_type", "power_usage")
                    .field("avg", self._ensure_float(powu["avg"]))
                    .field("max", self._ensure_float(powu["max"]))
                    .field("min", self._ensure_float(powu["min"]))
                    .field("count", float(powu["count"]))
                    .field("median", self._ensure_float(powu["median"]))
                    .field("std", self._ensure_float(powu["std"]))
                )

            door = data["door"]
            if door:
                points.append(
                    Point("door_stats")
                    .tag("sensor_id", sensor_id)
                    .field("open_count", float(door["counts"].get("open", 0)))
                    .field("closed_count", float(door["counts"].get("closed", 0)))
                    .field("open_duration_sec", self._ensure_float(door["open_duration_sec"]))
                )

        if points:
            try:
                self.write_api.write(bucket=self.bucket, org=self.org, record=points)
                print(f"✅ Successfully wrote {len(points)} points to InfluxDB")
            except Exception as e:
                print(f"❌ Failed to write to InfluxDB: {e}")
