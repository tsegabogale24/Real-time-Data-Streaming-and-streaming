import { useEffect, useMemo, useRef, useState } from "react";
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  ResponsiveContainer,
  BarChart,
  Bar,
  Legend,
} from "recharts";

const API_URL = import.meta.env.VITE_API_URL ?? "http://localhost:8000";
const WS_URL = import.meta.env.VITE_WS_URL ?? "ws://localhost:8000/ws";

// ---------- small helpers ----------
const formatNumber = (value, digits = 1) => {
  if (value === null || value === undefined || Number.isNaN(value)) return "—";
  if (Math.abs(value) >= 1000) {
    const units = ["", "k", "M", "G"];
    let u = 0;
    let v = value;
    while (Math.abs(v) >= 1000 && u < units.length - 1) {
      v /= 1000;
      u += 1;
    }
    return `${v.toFixed(digits)}${units[u]}`;
  }
  return value.toFixed(digits);
};

const formatPercent = (value, digits = 0) => {
  if (value === null || value === undefined || Number.isNaN(value)) return "—";
  return `${value.toFixed(digits)}%`;
};

function StatusPill({ status }) {
  const colors = {
    connecting: "#f59e0b",
    connected: "#22c55e",
    disconnected: "#ef4444",
  };
  return (
    <span className="pill" style={{ backgroundColor: colors[status] || "#999" }}>
      {status}
    </span>
  );
}

function AlertList({ alerts }) {
  if (!alerts.length) return <p className="muted">No alerts yet.</p>;
  return (
    <ul className="list">
      {alerts.map((a, idx) => (
        <li key={`${a.timestamp}-${idx}`}>
          <span className="list-title">{new Date(a.timestamp).toLocaleTimeString()}</span>
          <span>{a.message}</span>
        </li>
      ))}
    </ul>
  );
}

function LiveFeed({ readings }) {
  if (!readings.length) return <p className="muted">Waiting for sensor data…</p>;
  return (
    <div className="table">
      <div className="table-head">
        <span>Sensor</span>
        <span>Temp (°C)</span>
        <span>Humidity (%)</span>
        <span>Power (W)</span>
        <span>Door</span>
        <span>Time</span>
      </div>
      {readings.map((r, idx) => (
        <div className="table-row" key={`${r.timestamp}-${idx}`}>
          <span className="mono">{r.sensor_id}</span>
          <span>{r.temperature}</span>
          <span>{r.humidity}</span>
          <span>{r.power_usage}</span>
          <span>{r.door_status}</span>
          <span>{new Date(r.timestamp).toLocaleTimeString()}</span>
        </div>
      ))}
    </div>
  );
}

function SensorGrid({ stats }) {
  const sensorIds = Object.keys(stats);
  if (!sensorIds.length) return <p className="muted">No aggregates yet.</p>;

  return (
    <div className="grid">
      {sensorIds.map((sid) => {
        const snap = stats[sid];
        return (
          <div className="card" key={sid}>
            <div className="card-title">
              <span className="mono sensor-pill">{sid}</span>
            </div>
            <div className="card-row">
              <span>Temperature (avg)</span>
              <span>{formatNumber(snap.temperature?.avg, 1)} °C</span>
            </div>
            <div className="card-row">
              <span>Humidity (avg)</span>
              <span>{formatPercent(snap.humidity?.avg, 0)}</span>
            </div>
            <div className="card-row">
              <span>Power (peak)</span>
              <span>{formatNumber(snap.power_usage?.max, 1)} W</span>
            </div>
            <div className="card-row">
              <span>Door open (last 5m)</span>
              <span>{formatNumber(snap.door?.open_duration_sec, 1)} s</span>
            </div>
          </div>
        );
      })}
    </div>
  );
}

function TemperatureChart({ readings }) {
  if (!readings.length) return <p className="muted">Charts will appear once data flows in.</p>;

  const data = readings
    .slice(0)
    .reverse()
    .map((r) => ({
      time: new Date(r.timestamp).toLocaleTimeString(),
      temperature: r.temperature,
      power_usage: r.power_usage,
    }));

  return (
    <div className="card chart-card">
      <div className="section-head">
        <h2>Temperature & Power (recent)</h2>
      </div>
      <ResponsiveContainer width="100%" height={260}>
        <LineChart data={data} margin={{ left: -20, right: 10, top: 10, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
          <XAxis dataKey="time" minTickGap={20} />
          <YAxis yAxisId="left" tickFormatter={(v) => `${v}°`} />
          <YAxis yAxisId="right" orientation="right" tickFormatter={(v) => `${Math.round(v)}W`} />
          <Tooltip />
          <Legend />
          <Line
            yAxisId="left"
            type="monotone"
            dataKey="temperature"
            stroke="#3b82f6"
            dot={false}
            name="Temperature (°C)"
          />
          <Line
            yAxisId="right"
            type="monotone"
            dataKey="power_usage"
            stroke="#f97316"
            dot={false}
            name="Power (W)"
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}

function PowerByRoomChart({ stats }) {
  const sensorIds = Object.keys(stats);
  if (!sensorIds.length) return null;

  const data = sensorIds.map((sid) => ({
    sensor: sid,
    avgPower: stats[sid].power_usage?.avg ?? 0,
  }));

  return (
    <div className="card chart-card">
      <div className="section-head">
        <h2>Average Power by Room</h2>
      </div>
      <ResponsiveContainer width="100%" height={240}>
        <BarChart data={data} margin={{ left: -20, right: 10, top: 10, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
          <XAxis dataKey="sensor" />
          <YAxis tickFormatter={(v) => `${Math.round(v)}W`} />
          <Tooltip formatter={(v) => `${Math.round(v)} W`} />
          <Bar dataKey="avgPower" fill="#22c55e" radius={[6, 6, 0, 0]} />
        </BarChart>
      </ResponsiveContainer>
    </div>
  );
}

export default function App() {
  const [status, setStatus] = useState("connecting");
  const [readings, setReadings] = useState([]);
  const [alerts, setAlerts] = useState([]);
  const [stats, setStats] = useState({});
  const [lastSnapshot, setLastSnapshot] = useState(null);
  const reconnectRef = useRef();

  // Fetch initial snapshot so UI is not empty.
  useEffect(() => {
    fetch(`${API_URL}/snapshot`)
      .then((res) => res.json())
      .then((body) => {
        setStats(body.data ?? {});
        setLastSnapshot(body.generated_at ?? null);
      })
      .catch(() => {});
  }, []);

  // WebSocket connection with simple retry.
  useEffect(() => {
    let ws;
    let reconnectTimer;

    const connect = () => {
      setStatus("connecting");
      ws = new WebSocket(WS_URL);

      ws.onopen = () => setStatus("connected");
      ws.onclose = () => {
        setStatus("disconnected");
        reconnectTimer = setTimeout(connect, 1500);
      };
      ws.onerror = () => ws.close();
      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "sensor_reading" && msg.data) {
            setReadings((prev) => [msg.data, ...prev].slice(0, 50));
          } else if (msg.type === "snapshot") {
            setStats(msg.data ?? {});
            setLastSnapshot(msg.timestamp ?? null);
          } else if (msg.type === "alert") {
            setAlerts((prev) => [{ message: msg.message, timestamp: msg.timestamp }, ...prev].slice(0, 6));
          }
        } catch (err) {
          console.error("Bad message", err);
        }
      };
    };

    connect();
    reconnectRef.current = () => {
      clearTimeout(reconnectTimer);
      ws && ws.close();
    };

    return () => {
      clearTimeout(reconnectTimer);
      ws && ws.close();
    };
  }, []);

  const readingCount = useMemo(() => readings.length, [readings]);

  const globalMetrics = useMemo(() => {
    const sensors = Object.values(stats || {});
    if (!sensors.length) return { avgTemp: null, avgHumidity: null, totalPower: null };

    let tSum = 0;
    let tCount = 0;
    let hSum = 0;
    let hCount = 0;
    let pSum = 0;

    sensors.forEach((s) => {
      if (s.temperature?.avg != null) {
        tSum += s.temperature.avg;
        tCount += 1;
      }
      if (s.humidity?.avg != null) {
        hSum += s.humidity.avg;
        hCount += 1;
      }
      if (s.power_usage?.avg != null) {
        pSum += s.power_usage.avg;
      }
    });

    return {
      avgTemp: tCount ? tSum / tCount : null,
      avgHumidity: hCount ? hSum / hCount : null,
      totalPower: pSum || null,
    };
  }, [stats]);

  return (
    <div className="page">
      <header className="header">
        <div>
          <p className="eyebrow">Smart Home Simulation</p>
          <h1>Real-time IoT Dashboard</h1>
        </div>
        <div className="header-actions">
          <StatusPill status={status} />
          {lastSnapshot && <span className="muted">Snapshot: {new Date(lastSnapshot).toLocaleTimeString()}</span>}
        </div>
      </header>

      <section>
        <div className="section-head">
          <h2>Home overview (5s refresh)</h2>
          <span className="muted">
            {Object.keys(stats).length} sensors · live from stream / analytics
          </span>
        </div>
        <div className="overview-grid">
          <div className="card overview-card">
            <div className="label">Avg temperature</div>
            <div className="value">{formatNumber(globalMetrics.avgTemp, 1)} °C</div>
            <div className="hint">Across active rooms</div>
          </div>
          <div className="card overview-card">
            <div className="label">Avg humidity</div>
            <div className="value">{formatPercent(globalMetrics.avgHumidity, 0)}</div>
            <div className="hint">Comfort band ~40–60%</div>
          </div>
          <div className="card overview-card">
            <div className="label">Total power draw</div>
            <div className="value">{formatNumber(globalMetrics.totalPower, 1)} W</div>
            <div className="hint">Approximate instantaneous usage</div>
          </div>
        </div>
        <SensorGrid stats={stats} />
      </section>

      <section className="charts-layout">
        <TemperatureChart readings={readings} />
        <PowerByRoomChart stats={stats} />
      </section>

      <section className="two-col">
        <div>
          <div className="section-head">
            <h2>Live Feed</h2>
            <span className="muted">{readingCount} recent events</span>
          </div>
          <LiveFeed readings={readings} />
        </div>

        <div>
          <div className="section-head">
            <h2>Alerts</h2>
          </div>
          <div className="card">
            <AlertList alerts={alerts} />
          </div>
        </div>
      </section>
    </div>
  );
}

