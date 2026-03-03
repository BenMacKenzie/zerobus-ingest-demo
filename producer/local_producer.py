"""
Zerobus IoT Demo — Local Producer Script

Standalone producer for local development and testing.
Streams synthetic IoT sensor events to the same Delta table as the app.

Usage:
    export DATABRICKS_TOKEN=<your-pat-token>
    python local_producer.py [--eps 50] [--devices 5] [--duration 60]

Requires:
    pip install databricks-zerobus-ingest-sdk
"""

import argparse
import random
import signal
import sys
import time
from datetime import datetime, timezone

ZEROBUS_HOST = "https://7474652257397569.zerobus.us-east-1.cloud.databricks.com"
DATABRICKS_HOST = "https://fevm-serverless-stable-1dpktm.cloud.databricks.com"
ZEROBUS_TABLE = "serverless_stable_1dpktm_catalog.zerobus_demo.iot_events"


def parse_args():
    parser = argparse.ArgumentParser(description="Zerobus IoT local producer")
    parser.add_argument("--eps", type=int, default=10, help="Events per second (default: 10)")
    parser.add_argument("--devices", type=int, default=5, help="Number of simulated devices (default: 5)")
    parser.add_argument("--duration", type=int, default=0, help="Run duration in seconds (0 = run forever)")
    parser.add_argument("--token", type=str, default=None, help="Databricks PAT token (or set DATABRICKS_TOKEN env var)")
    return parser.parse_args()


def main():
    import os
    from zerobus.sdk.sync import ZerobusSdk
    from zerobus.sdk.shared import HeadersProvider, RecordType, StreamConfigurationOptions, TableProperties

    args = parse_args()

    token = args.token or os.environ.get("DATABRICKS_TOKEN", "")
    if not token:
        print("ERROR: Set DATABRICKS_TOKEN env var or pass --token")
        sys.exit(1)

    class TokenHeadersProvider(HeadersProvider):
        def __new__(cls):
            return super().__new__(cls)
        def get_headers(self):
            return [
                ("authorization", f"Bearer {token}"),
                ("x-databricks-zerobus-table-name", ZEROBUS_TABLE),
            ]

    import json as _json
    sdk = ZerobusSdk(ZEROBUS_HOST, DATABRICKS_HOST)
    options = StreamConfigurationOptions(record_type=RecordType.JSON)
    table_props = TableProperties(ZEROBUS_TABLE)

    print(f"Connecting to Zerobus: {ZEROBUS_HOST}")
    print(f"Target table: {ZEROBUS_TABLE}")
    print(f"Config: {args.eps} events/sec, {args.devices} devices")
    print("Press Ctrl+C to stop.\n")

    stream = sdk.create_stream("", "", table_props, options, headers_provider=TokenHeadersProvider())
    devices = [f"device-{i:03d}" for i in range(args.devices)]
    interval = 1.0 / args.eps if args.eps > 0 else 0.1
    total_sent = 0
    start_time = time.time()
    stop = [False]

    def handle_signal(sig, frame):
        stop[0] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        while not stop[0]:
            if args.duration > 0 and (time.time() - start_time) >= args.duration:
                break

            tick = time.time()
            record = _json.dumps({
                "device_id": random.choice(devices),
                "timestamp": int(datetime.now(timezone.utc).timestamp() * 1_000_000),
                "temperature": round(random.uniform(18.0, 35.0), 2),
                "pressure": round(random.uniform(990.0, 1020.0), 2),
                "humidity": round(random.uniform(30.0, 90.0), 2),
            })
            stream.ingest_record_nowait(record)
            total_sent += 1

            if total_sent % 100 == 0:
                elapsed = time.time() - start_time
                rate = total_sent / elapsed
                print(f"  Sent {total_sent:,} events — {rate:.1f} events/sec", end="\r")

            sleep_time = interval - (time.time() - tick)
            if sleep_time > 0:
                time.sleep(sleep_time)
    finally:
        print(f"\nFlushing stream...")
        stream.flush()
        stream.close()
        elapsed = time.time() - start_time
        print(f"Done. Sent {total_sent:,} events in {elapsed:.1f}s ({total_sent/elapsed:.1f} events/sec)")


if __name__ == "__main__":
    main()
