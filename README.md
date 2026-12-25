<div align="center">

# EveLog

**Lightweight, device-agnostic HTTP event ingestion & daily rotating log daemon in Rust for Raspberry Pi, DietPi, ESP32, and edge Linux.**

[![CI](https://github.com/viruchith/EveLog/actions/workflows/ci.yml/badge.svg)](https://github.com/viruchith/EveLog/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-orange?logo=rust)](https://www.rust-lang.org/)
[![Platform](https://img.shields.io/badge/Platform-ARMv7%20%7C%20DietPi%20%7C%20Linux-c51a4a?logo=raspberrypi)](deploy/cross-compile.sh)
[![Version](https://img.shields.io/badge/Version-0.4.0-blue)](CHANGELOG.md)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)

[Architecture & Internals](TECHNICAL.md) · [Listeners Guide](LISTENERS.md) · [Changelog](CHANGELOG.md) · [Quickstart](#quickstart) · [API Reference](#api-reference) · [Deploy to DietPi](#deploy-to-dietpi)

</div>

---

**EveLog** (`evelog`) is a single-binary, low-footprint HTTP event logger built with [Axum](https://github.com/tokio-rs/axum) and [Tokio](https://tokio.rs/). It replaces fragile microcontroller flash logging (e.g., ESP32 door monitors, DHT22 environmental sensors, network watchdogs) with a durable, RAMlog-safe JSONL and CSV ingestion service designed for resource-constrained single-board computers like the **Raspberry Pi 2B running DietPi**.

## Why EveLog?

- **RAMlog-Safe Persistence:** Writes strictly to your configured persistent `log_dir` (never `/var/log` or `/tmp`), eliminating silent log loss on power outages or reboots.
- **Non-Blocking Ingestion & Backpressure:** HTTP handlers enqueue validated events into a bounded `tokio::sync::mpsc` channel; a single writer actor drains sequentially to prevent interleaved or corrupted lines, returning `503 Service Unavailable` when full.
- **Device-Agnostic Envelope:** Accepts events from any HTTP client (ESP32, RP2040, bash scripts, cron jobs, Python services) with server-side UTC and local RFC 3339 timestamps.
- **Daily Log Rotation & Retention Pruning:** Rotates `events_YYYY-MM-DD.jsonl` and optional `telemetry_YYYY-MM-DD.csv` daily by local date and automatically prunes files older than `retention_days` (default: 35) using strict filename-date parsing.
- **Secure by Default:** Constant-time Bearer token authentication (`subtle::ConstantTimeEq`), redacted config debug output, request body size limits, and hardened `systemd` sandboxing.
- **Minimal Edge Footprint:** Compiles to a single ARMv7 binary (`armv7-unknown-linux-gnueabihf`) with no external runtime dependencies or database server required.

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Quickstart](#quickstart)
- [Configuration](#configuration)
- [API Reference](#api-reference)
- [Python Smoke-Test Tooling](#python-smoke-test-tooling)
- [Deploy to DietPi](#deploy-to-dietpi)
- [Testing & CI](#testing--ci)
- [Documentation](#documentation)
- [Author & License](#author--license)

## Architecture Overview

```mermaid
flowchart TD
    Clients["ESP32 / IoT / LAN Clients"] -->|"POST /events (Bearer token)"| Server["Axum HTTP Server"]
    Clients -->|"GET /health"| Health["Health Endpoint (200 OK)"]
    Server --> Checks["Constant-time token check -> Body limit (<= 64 KB) -> JSON validation"]
    Checks -->|"1. Authoritative mpsc (503 if full)"| Writer["Single Writer Actor Task"]
    Checks -.->|"2. Optional SSE broadcast"| SSE["GET /events/stream (SSE)"]
    Checks -.->|"3. Optional non-blocking mpsc"| WH["Webhook Worker (HMAC-SHA256 + retries)"]
    Checks -.->|"4. Optional non-blocking mpsc"| MQ["MQTT Publisher (evelog/device/type)"]
    Writer -->|"Daily JSONL append (flushed per event)"| JSONL["logs/events_YYYY-MM-DD.jsonl"]
    Writer -->|"Optional CSV mirror (telemetry.env & csv_mirrors)"| CSV["logs/telemetry_*.csv"]
    Pruner["Retention Pruner (startup + periodic)"] -->|"Delete files older than retention_days"| JSONL
    Pruner -->|"Delete files older than retention_days"| CSV
```

For sequence diagrams, shutdown guarantees, run/maintain procedures, and line-by-line implementation citations, read **[TECHNICAL.md](TECHNICAL.md)**.

## Quickstart

Run EveLog locally with environment overrides (no config file required):

```bash
EVELOG_AUTH_TOKEN="dev-secret-token" \
EVELOG_LOG_DIR="./logs" \
EVELOG_BIND_ADDR="127.0.0.1:8080" \
cargo run
```

Or copy [`config.example.toml`](config.example.toml) and pass it explicitly:

```bash
cp config.example.toml config.toml
# Edit config.toml and set a strong auth_token (e.g., `openssl rand -hex 32`)
cargo run -- --config ./config.toml
```

## Configuration

EveLog loads settings from a TOML file (`--config <path>`, defaulting to `./config.toml`). Any field can be overridden via `EVELOG_*` environment variables:

| Key | Type | Default | Env Override | Description |
| :--- | :--- | :--- | :--- | :--- |
| `bind_addr` | `String` | `"0.0.0.0:8080"` | `EVELOG_BIND_ADDR` | TCP listen address |
| `log_dir` | `PathBuf` | `"/home/dietpi/evelog/logs"` | `EVELOG_LOG_DIR` | Persistent directory for JSONL/CSV logs |
| `auth_token` | `String` | `""` *(optional if `auth_tokens` set)* | `EVELOG_AUTH_TOKEN` | Single shared Bearer token for `POST /events` |
| `auth_tokens` | `Table` | `{}` *(optional if `auth_token` set)* | `EVELOG_AUTH_TOKENS` | Named per-client Bearer tokens (`label = "token"`; env: `l1=t1,l2=t2`), **not** bound to `device` |
| `retention_days` | `u64` | `35` | `EVELOG_RETENTION_DAYS` | Days to retain daily rotated log files |
| `queue_capacity` | `usize` | `1024` | `EVELOG_QUEUE_CAPACITY` | Bounded `mpsc` channel capacity |
| `max_body_bytes` | `usize` | `65536` | `EVELOG_MAX_BODY_BYTES` | Maximum JSON payload size (bytes) |
| `csv_mirror_enabled` | `bool` | `true` | `EVELOG_CSV_MIRROR` | Mirror `telemetry.env` events to `telemetry_YYYY-MM-DD.csv` |
| `csv_mirrors` | `Table` | `{}` | *(TOML only)* | Optional per-type CSV mirrors (`"event.type" = ["field1", "field2"]`) written to `telemetry_<slug>_YYYY-MM-DD.csv` |
| `prune_interval_secs` | `u64` | `3600` | `EVELOG_PRUNE_INTERVAL_SECS` | Interval between retention passes |

### Per-Client / Per-Device Tokens (Unbound)

Use `[auth_tokens]` to give each client its own independent Bearer token so you can rotate or revoke a single client without updating every other client. Tokens are **not** bound to the JSON payload's `device` field — any valid configured token authenticates the request:

```toml
# Omit `auth_token` to allow only the named tokens below,
# or keep both during migration.
[auth_tokens]
esp32-door-01 = "replace-with-openssl-rand-hex-32"
esp32-dht-01  = "replace-with-another-openssl-rand-hex-32"
mac-cli       = "replace-with-another-openssl-rand-hex-32"
```

Duplicate token values are rejected at startup, and the label `"default"` is reserved whenever `auth_token` is set.

### Custom Per-Type Telemetry CSV Mirrors

Keep the built-in `telemetry.env` CSV mirror unchanged and add separate daily CSV files for other event types using `[csv_mirrors]`:

```toml
[csv_mirrors]
"telemetry.power" = ["voltage_v", "current_a", "power_w"]
"telemetry.soil"  = ["moisture_pct", "soil_temp_c"]
```

- Each entry writes to `telemetry_<slug>_YYYY-MM-DD.csv` (e.g., `telemetry_power_2026-12-24.csv`) with header `timestamp,device,<fields...>`.
- Optional leading `telemetry.` is stripped and slugs are sanitized to `[a-z0-9-]` (max 32 chars).
- Custom mirror CSVs are automatically rotated daily and pruned by retention rules.
- Change column lists only at day rollover (or rename that day's CSV) so existing rows stay aligned with the header.

### Real-Time Event Listeners (SSE, Webhooks, MQTT)

All three listener modes are **disabled by default** and independently toggleable — enable **none**, **any one**, **any two**, or **all three** in `config.toml` with zero impact on disk durability (`POST /events` only returns `503` if the writer queue is full):

- **SSE (`[sse].enabled = true`):** Mounts authenticated `GET /events/stream` supporting `?device=`, `?type=`, `?type_prefix=`, and `?min_severity=`.
  ```bash
  curl -N -H "Authorization: Bearer dev-secret-token" \
    "http://127.0.0.1:8080/events/stream?type_prefix=door.&min_severity=warn"
  ```
- **Webhooks (`[webhooks].enabled = true`):** Delivers matching events to `[[webhooks.targets]]` via HTTP `POST` with retries, exponential backoff, optional Bearer auth, and optional HMAC-SHA256 `X-EveLog-Signature-256: sha256=<hex>` signing (`hmac_secret`).
- **MQTT (`[mqtt].enabled = true`):** Publishes matching events to `<topic_prefix>/<sanitized_device>/<sanitized_type>` with automatic reconnect and optional pure-Rust TLS (`use_tls = true`).

See [LISTENERS.md](LISTENERS.md) for the complete setup, client code examples (Python, `curl`, Home Assistant, Mosquitto), scenario matrix, and troubleshooting guide. See [config.example.toml](config.example.toml) for template config and [TECHNICAL.md](TECHNICAL.md) for internals.

## API Reference

### `GET /health` *(Unauthenticated)*

```bash
curl -s http://127.0.0.1:8080/health | jq
```

`200 OK`:

```json
{
  "status": "ok",
  "version": "0.4.0",
  "uptime_secs": 42,
  "queue_capacity": 1024
}
```

### `POST /events` *(Bearer Auth Required)*

```bash
curl -i -X POST http://127.0.0.1:8080/events \
  -H "Authorization: Bearer dev-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "device": "esp32-door-01",
    "type": "door.open",
    "severity": "warn",
    "data": { "armed": true, "rssi": -58 }
  }'
```

`202 Accepted`:

```json
{
  "ok": true,
  "accepted": true
}
```

#### Telemetry Mirror (`type: "telemetry.env"`)

```bash
curl -i -X POST http://127.0.0.1:8080/events \
  -H "Authorization: Bearer dev-secret-token" \
  -H "Content-Type: application/json" \
  -d '{
    "device": "esp32-dht22-01",
    "type": "telemetry.env",
    "severity": "info",
    "data": { "temp_c": 24.5, "humidity_pct": 55.2 }
  }'
```

| Status | Meaning |
| :--- | :--- |
| `202 Accepted` | Event validated and enqueued to writer actor |
| `400 Bad Request` | Malformed JSON or failed schema validation |
| `401 Unauthorized` | Missing, malformed, or invalid Bearer token |
| `413 Payload Too Large` | Request body exceeds `max_body_bytes` |
| `503 Service Unavailable` | Bounded writer queue is full or closed |

## Python Smoke-Test Tooling

Simulate IoT/ESP32 payloads locally using the optional Python helper inside [`tools/`](tools/):

```bash
./tools/setup_venv.sh
source tools/.venv/bin/activate
python tools/send_test_event.py \
  --url http://127.0.0.1:8080/events \
  --token dev-secret-token \
  --device esp32-dht22-01 \
  --type telemetry.env \
  --severity info \
  --data '{"temp_c": 24.5, "humidity_pct": 55.2}'
```

## Deploy to DietPi

1. Cross-compile for Raspberry Pi 2B (`armv7-unknown-linux-gnueabihf`) using [`deploy/cross-compile.sh`](deploy/cross-compile.sh):

```bash
./deploy/cross-compile.sh
```

2. Transfer the binary, config template, and hardened [`systemd` unit](deploy/evelog.service):

```bash
ssh dietpi@<pi-ip> "mkdir -p /home/dietpi/evelog/logs"
scp target/armv7-unknown-linux-gnueabihf/release/evelog dietpi@<pi-ip>:/tmp/evelog
scp config.example.toml dietpi@<pi-ip>:/home/dietpi/evelog/config.toml
scp deploy/evelog.service dietpi@<pi-ip>:/tmp/evelog.service
```

3. Set a strong `auth_token` in `/home/dietpi/evelog/config.toml`, then install and enable the service:

```bash
ssh dietpi@<pi-ip> "
  sudo mv /tmp/evelog /usr/local/bin/evelog &&
  sudo chmod 755 /usr/local/bin/evelog &&
  chmod 600 /home/dietpi/evelog/config.toml &&
  sudo mv /tmp/evelog.service /etc/systemd/system/evelog.service &&
  sudo systemctl daemon-reload &&
  sudo systemctl enable --now evelog
"
```

4. Verify status and logs:

```bash
sudo systemctl status evelog
sudo journalctl -u evelog -f
```

See the full operations, backup, upgrade, and troubleshooting guide in **[TECHNICAL.md](TECHNICAL.md#4-run-deploy--maintain-guide)**.

## Testing & CI

Every push and pull request to `main` is validated by [GitHub Actions CI](.github/workflows/ci.yml):

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
cargo build --release --locked
bash -n tools/setup_venv.sh deploy/cross-compile.sh
python3 -m py_compile tools/send_test_event.py
```

## Documentation

| Document | Contents |
| :--- | :--- |
| **[README.md](README.md)** | Project overview, quickstart, API reference, and deployment summary |
| **[TECHNICAL.md](TECHNICAL.md)** | Architecture diagrams, run/deploy/maintain runbook, security model, and file-by-file implementation citations |
| **[LISTENERS.md](LISTENERS.md)** | Complete setup guide, client examples, scenario matrix, and troubleshooting for SSE, Webhooks (HMAC-SHA256), and MQTT |
| **[CHANGELOG.md](CHANGELOG.md)** | Release history following *Keep a Changelog* |

## Author & License

**EveLog** — Lightweight, device-agnostic HTTP event ingestion and rotating log daemon.  
Copyright (C) 2026 **Viruchith Ganesan**

- Website: [viruchith.com](https://viruchith.com)
- Email: [contact@viruchith.com](mailto:contact@viruchith.com)

This program is free software: you can redistribute it and/or modify it under the terms of the **GNU General Public License** as published by the Free Software Foundation, **version 3** of the License.

This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for more details.

You should have received a copy of the GNU General Public License along with this program in [`LICENSE`](LICENSE). If not, see <https://www.gnu.org/licenses/>.
