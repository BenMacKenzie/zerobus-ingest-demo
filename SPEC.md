# Zerobus Ingest Demo — Specification

## Overview

A near-real-time IoT data ingestion demo using Databricks Zerobus (gRPC). A control app lets the user configure and start/stop a producer that streams synthetic sensor events into a Delta table. An AI/BI dashboard visualizes the incoming data live.

## Target Workspace

| Field | Value |
|---|---|
| Workspace URL | https://fevm-serverless-stable-1dpktm.cloud.databricks.com |
| Catalog | `serverless_stable_1dpktm_catalog` |
| Schema | `zerobus_demo` |
| Table | `iot_events` |
| Full table path | `serverless_stable_1dpktm_catalog.zerobus_demo.iot_events` |

## Architecture

```
[ Databricks App ]──(gRPC / Zerobus)──► [ Zerobus Ingest API ]──► [ Delta Table: iot_events ]
  - UI: start/stop                                                          │
  - UI: set events/sec                                                      │
  - UI: live charts & metrics ◄──────────────────────────────────────────────┘

[ Local Python Script ]──(gRPC / Zerobus)──► [ Zerobus Ingest API ]──► (same table)
  - standalone producer for dev/testing
```

## Event Schema

Each ingested event contains:

| Field | Type | Description |
|---|---|---|
| `device_id` | STRING | Unique device identifier |
| `timestamp` | TIMESTAMP | Event time (UTC) |
| `temperature` | DOUBLE | Temperature reading (°C) |
| `pressure` | DOUBLE | Pressure reading (hPa) |
| `humidity` | DOUBLE | Humidity reading (%) |

## Components

### 1. Databricks App (Producer + UI)
- **Is itself a producer** — sends IoT events directly via Zerobus gRPC
- UI controls: start/stop streaming, set events/sec, set number of simulated devices
- Built-in visualizations querying `iot_events` directly:
  - Events/sec throughput chart (live)
  - Latest sensor readings per device
  - Temperature, pressure, humidity time series
- Deployed as a Databricks App on the target workspace

### 2. Producer — Local Python Script
- Standalone Python script for local development/testing
- Same event schema and configurable throughput (CLI arg)
- Connects to the same Zerobus ingest endpoint

## Deployment

Deployed via **Databricks Asset Bundles (DABs)**.

```
zerobus-ingest-demo/
├── databricks.yml          # DABs bundle config
├── SPEC.md                 # This file
├── app/                    # Databricks App (producer + UI)
│   ├── app.py              # FastAPI/Dash backend — runs gRPC producer loop
│   ├── app.yaml            # Databricks App manifest
│   └── requirements.txt
├── producer/
│   └── local_producer.py   # Local Python producer script
├── resources/
└── setup/
    └── init_schema.sql     # Creates catalog schema and table
```

## Configuration

| Parameter | Default | Configurable via |
|---|---|---|
| Events per second | 100 | App UI |
| Number of devices | 10 | App UI |
| Target table | `serverless_stable_1dpktm_catalog.zerobus_demo.iot_events` | `databricks.yml` |

## Open Questions / TBD

- [ ] Confirm Zerobus ingest endpoint URL for this workspace
- [ ] Authentication method for the app to trigger jobs (PAT vs service principal)
- [ ] Dashboard refresh interval target (e.g. 10s, 30s)
- [ ] Whether the local producer script should be packaged as a CLI with `uv`/`pip` installable entry point
