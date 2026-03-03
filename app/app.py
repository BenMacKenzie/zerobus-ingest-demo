"""
Zerobus IoT Ingest Demo — Databricks App

FastAPI backend that:
- Acts as a Zerobus producer, streaming synthetic IoT events directly via gRPC
- Exposes REST endpoints for start/stop/status/config
- Queries the Delta table for live metrics served to the frontend
"""

import os
import random
import time
import threading
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from zerobus.sdk.sync import ZerobusSdk
from zerobus.sdk.shared import (
    RecordType,
    StreamConfigurationOptions,
    TableProperties,
)
from databricks.sdk import WorkspaceClient

# ---------------------------------------------------------------------------
# Config (from app.yaml env vars, with fallbacks for local dev)
# ---------------------------------------------------------------------------
ZEROBUS_HOST = os.environ["ZEROBUS_HOST"]
DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "")
ZEROBUS_TABLE = os.environ["ZEROBUS_TABLE"]
WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "")
# App SP credentials for Zerobus M2M OAuth and SQL queries (auto-injected by Databricks App runtime)
DATABRICKS_CLIENT_ID = os.environ.get("DATABRICKS_CLIENT_ID", "")
DATABRICKS_CLIENT_SECRET = os.environ.get("DATABRICKS_CLIENT_SECRET", "")


# ---------------------------------------------------------------------------
# Producer state
# ---------------------------------------------------------------------------
class ProducerState:
    def __init__(self):
        self.running = False
        self.events_per_second = 10
        self.num_devices = 5
        self.total_sent = 0
        self.total_errors = 0
        self.started_at: Optional[float] = None
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    def start(self, events_per_second: int, num_devices: int):
        with self._lock:
            if self.running:
                return
            self.events_per_second = events_per_second
            self.num_devices = num_devices
            self.running = True
            self.started_at = time.time()
            self._thread = threading.Thread(target=_producer_loop, args=(self,), daemon=True)
            self._thread.start()

    def stop(self):
        with self._lock:
            self.running = False

    def snapshot(self):
        elapsed = (time.time() - self.started_at) if self.started_at else 0
        actual_rate = self.total_sent / elapsed if elapsed > 0 else 0
        return {
            "running": self.running,
            "events_per_second": self.events_per_second,
            "num_devices": self.num_devices,
            "total_sent": self.total_sent,
            "total_errors": self.total_errors,
            "elapsed_seconds": round(elapsed, 1),
            "actual_rate": round(actual_rate, 1),
        }


state = ProducerState()


# ---------------------------------------------------------------------------
# Producer loop (runs in background thread)
# ---------------------------------------------------------------------------
def _producer_loop(s: ProducerState):
    import json as _json

    sdk = ZerobusSdk(ZEROBUS_HOST, DATABRICKS_HOST)
    options = StreamConfigurationOptions(record_type=RecordType.JSON)
    table_props = TableProperties(ZEROBUS_TABLE)

    try:
        stream = sdk.create_stream(DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET, table_props, options)
    except Exception as e:
        print(f"[producer] Failed to open stream: {e}")
        s.running = False
        return

    devices = [f"device-{i:03d}" for i in range(s.num_devices)]
    interval = 1.0 / s.events_per_second if s.events_per_second > 0 else 0.1

    print(f"[producer] Started — {s.events_per_second} events/sec across {s.num_devices} devices")

    try:
        while s.running:
            now = time.time()
            record = _json.dumps({
                "device_id": random.choice(devices),
                "timestamp": int(datetime.now(timezone.utc).timestamp() * 1_000_000),
                "temperature": round(random.uniform(18.0, 35.0), 2),
                "pressure": round(random.uniform(990.0, 1020.0), 2),
                "humidity": round(random.uniform(30.0, 90.0), 2),
            })
            try:
                stream.ingest_record_nowait(record)
                with s._lock:
                    s.total_sent += 1
            except Exception as e:
                print(f"[producer] Ingest error: {e}")
                with s._lock:
                    s.total_errors += 1
                try:
                    stream.close()
                    stream = sdk.create_stream(DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET, table_props, options)
                except Exception:
                    pass

            # Rate limiting
            elapsed = time.time() - now
            sleep_time = interval - elapsed
            if sleep_time > 0:
                time.sleep(sleep_time)
    finally:
        try:
            stream.flush()
            stream.close()
        except Exception:
            pass
        print("[producer] Stopped")


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
app = FastAPI(title="Zerobus IoT Demo")
app.mount("/static", StaticFiles(directory="static"), name="static")


# ---------------------------------------------------------------------------
# API models
# ---------------------------------------------------------------------------
class StartRequest(BaseModel):
    events_per_second: int = 10
    num_devices: int = 5


# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------
@app.post("/api/start")
def start_producer(req: StartRequest):
    if req.events_per_second < 1 or req.events_per_second > 1000:
        return {"error": "events_per_second must be between 1 and 1000"}
    if req.num_devices < 1 or req.num_devices > 100:
        return {"error": "num_devices must be between 1 and 100"}
    state.start(req.events_per_second, req.num_devices)
    return {"status": "started", **state.snapshot()}


@app.post("/api/stop")
def stop_producer():
    state.stop()
    return {"status": "stopped", **state.snapshot()}


@app.get("/api/status")
def get_status():
    return state.snapshot()


@app.get("/api/metrics")
def get_metrics():
    """Query Delta table for live visualization data."""
    if not WAREHOUSE_ID:
        return {"error": "Warehouse not configured"}

    try:
        w = WorkspaceClient(
            host=DATABRICKS_HOST,
            client_id=DATABRICKS_CLIENT_ID,
            client_secret=DATABRICKS_CLIENT_SECRET,
        )

        # Events per minute over the last 10 minutes
        throughput_sql = f"""
            SELECT
                date_trunc('minute', timestamp) AS minute,
                COUNT(*) AS event_count
            FROM {ZEROBUS_TABLE}
            WHERE timestamp >= current_timestamp() - INTERVAL 10 MINUTES
            GROUP BY 1 ORDER BY 1
        """

        # Latest reading per device
        latest_sql = f"""
            SELECT device_id,
                   MAX(timestamp) AS last_seen,
                   ROUND(AVG(temperature), 2) AS avg_temp,
                   ROUND(AVG(pressure), 2) AS avg_pressure,
                   ROUND(AVG(humidity), 2) AS avg_humidity,
                   COUNT(*) AS event_count
            FROM {ZEROBUS_TABLE}
            WHERE timestamp >= current_timestamp() - INTERVAL 5 MINUTES
            GROUP BY device_id
            ORDER BY last_seen DESC
            LIMIT 20
        """

        # Time-series for last 5 minutes (30s buckets)
        timeseries_sql = f"""
            SELECT
                from_unixtime(floor(unix_timestamp(timestamp) / 30) * 30) AS bucket,
                ROUND(AVG(temperature), 2) AS avg_temp,
                ROUND(AVG(pressure), 2) AS avg_pressure,
                ROUND(AVG(humidity), 2) AS avg_humidity,
                COUNT(*) AS events
            FROM {ZEROBUS_TABLE}
            WHERE timestamp >= current_timestamp() - INTERVAL 5 MINUTES
            GROUP BY 1 ORDER BY 1
        """

        def run_query(sql):
            resp = w.statement_execution.execute_statement(
                statement=sql,
                warehouse_id=WAREHOUSE_ID,
                wait_timeout="30s",
            )
            cols = [c.name for c in resp.manifest.schema.columns]
            col_types = [c.type_name.value for c in resp.manifest.schema.columns]
            rows = resp.result.data_array or []
            result = []
            for row in rows:
                d = {}
                for col, val, typ in zip(cols, row, col_types):
                    if val is None:
                        d[col] = None
                    elif typ in ("DOUBLE", "FLOAT", "DECIMAL"):
                        d[col] = float(val)
                    elif typ in ("LONG", "INT", "INTEGER", "SHORT", "BYTE"):
                        d[col] = int(val)
                    elif typ == "STRING" and col == "bucket":
                        # Normalize "2026-03-03 15:41:00" → "2026-03-03T15:41:00Z"
                        d[col] = val.replace(" ", "T") + "Z"
                    else:
                        d[col] = val
                result.append(d)
            return result

        return {
            "throughput": run_query(throughput_sql),
            "devices": run_query(latest_sql),
            "timeseries": run_query(timeseries_sql),
        }

    except Exception as e:
        return {"error": str(e)}


@app.get("/", response_class=HTMLResponse)
def index():
    with open("static/index.html") as f:
        return f.read()
