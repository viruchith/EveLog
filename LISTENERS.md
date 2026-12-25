# EveLog Listeners Setup Guide (SSE, Webhooks & MQTT)

Complete setup, integration, and troubleshooting guide for EveLog's three optional real-time event listeners: **Server-Sent Events (SSE)**, **Outgoing HTTP Webhooks** (with HMAC-SHA256 signing), and **MQTT**.

> **Related Docs:** [README.md](README.md) · [TECHNICAL.md](TECHNICAL.md) · [CHANGELOG.md](CHANGELOG.md) · [config.example.toml](config.example.toml)

---

## Table of Contents

1. [Overview & Scenario Matrix](#1-overview--scenario-matrix)
2. [Shared Event Filtering Rules](#2-shared-event-filtering-rules)
3. [Option 1: Server-Sent Events (`[sse]`)](#3-option-1-server-sent-events-sse)
4. [Option 2: Outgoing Webhooks (`[webhooks]`)](#4-option-2-outgoing-webhooks-webhooks)
5. [Option 3: MQTT Publisher (`[mqtt]`)](#5-option-3-mqtt-publisher-mqtt)
6. [Running Combinations (All 3, Any 2, Any 1, or None)](#6-running-combinations-all-3-any-2-any-1-or-none)
7. [Security Best Practices](#7-security-best-practices)
8. [Troubleshooting](#8-troubleshooting)

---

## 1. Overview & Scenario Matrix

All three listener modes live in the single `evelog` binary, **default to `enabled = false`**, and run strictly downstream of disk ingestion (`events_YYYY-MM-DD.jsonl` and CSV mirrors).

- `POST /events` only returns `503 Service Unavailable` when the **writer queue** is full.
- Slow SSE clients, offline webhook endpoints, or a down MQTT broker **never** block ESP32 ingestion or lose local log files.
- Disabled modes spawn zero background tasks, open zero sockets, and allocate zero queue buffers.

| Scenario | Recommended Mode | Why |
| :--- | :--- | :--- |
| Log-only archival (lowest RAM/CPU) | **None** | Default; zero fan-out overhead |
| Python/Go/bash script or dashboard on LAN reacting to `door.open` | **SSE** (`[sse]`) | No extra broker; built into Axum; instant push with query filters |
| Push notifications (ntfy, Discord/relay, custom HTTP service, Home Assistant webhook) | **Webhooks** (`[webhooks]`) | Retries with backoff, per-target filters, optional Bearer & HMAC-SHA256 signing |
| Home Assistant, Node-RED, or multiple independent subscribers via Mosquitto | **MQTT** (`[mqtt]`) | Standard wildcard pub/sub (`evelog/+/door.open`), automatic reconnect, optional TLS |
| Production home automation setup | **SSE + Webhooks + MQTT** | All three run concurrently from the same single `Arc<StoredEvent>` |

---

## 2. Shared Event Filtering Rules

SSE query parameters, `[[webhooks.targets]]`, and `[mqtt]` all share the same `EventFilter` logic ([src/filter.rs](src/filter.rs)):

| Field | Matching Rule | Empty / Default |
| :--- | :--- | :--- |
| `devices` | Exact match against `event.device` (**OR** within list) | Match all devices |
| `types` | Exact match against `event.type` (**OR** within list) | Match all types |
| `type_prefixes` | Prefix match against `event.type` (e.g., `"door."`) (**OR** within list) | Match all types |
| `min_severity` | Minimum level: `debug` < `info` < `warn` < `error` < `critical` | `debug` (match all) |

**Combination rules:**
- `types` and `type_prefixes` are combined with **OR** (if either matches, the type condition passes).
- Distinct fields (`devices`, type condition, `min_severity`) are combined with **AND**.

**Example:**
- `devices = ["esp32-door-01"]`, `types = ["alarm.breach"]`, `type_prefixes = ["door."]`, `min_severity = "warn"`
  - Matches `esp32-door-01` + `door.open` + `warn` ✅
  - Matches `esp32-door-01` + `alarm.breach` + `critical` ✅
  - Skips `esp32-door-01` + `door.closed` + `info` ❌ (below `min_severity`)
  - Skips `esp32-door-02` + `door.open` + `warn` ❌ (wrong device)
  - Skips `esp32-door-01` + `net.outage` + `error` ❌ (type doesn't match)

---

## 3. Option 1: Server-Sent Events (`[sse]`)

### 3.1 Configuration (`config.toml`)

```toml
[sse]
enabled = true             # ENV: EVELOG_SSE_ENABLED (default: false)
buffer_capacity = 256      # Bounded broadcast ring buffer (must be > 0)
max_subscribers = 32       # Max concurrent connections (must be > 0)
keepalive_secs = 15        # Keep-alive comment interval (must be > 0)
```

Restart EveLog after editing `config.toml`:

```bash
sudo systemctl restart evelog
```

Confirm startup log shows:

```text
INFO evelog: SSE event stream enabled at GET /events/stream buffer_capacity=256 max_subscribers=32 keepalive_secs=15
```

### 3.2 Endpoint & Wire Format

- **URL:** `GET /events/stream` *(returns `404 Not Found` when `[sse].enabled = false`)*
- **Auth:** Same Bearer token middleware as `POST /events` (works with `auth_token` or `[auth_tokens]`).
- **Query parameters** (all optional, comma-separated for lists):
  - `device=esp32-door-01,esp32-door-02`
  - `type=door.open,door.closed`
  - `type_prefix=door.,alarm.`
  - `min_severity=warn` *(invalid value returns `400 Bad Request`)*
- **Event frame:**
  ```text
  event: door.open
  data: {"received_at_utc":"2026-12-25T13:10:00.123Z","received_at_local":"2026-12-25T18:40:00.123+05:30","device":"esp32-door-01","type":"door.open","severity":"warn","data":{"armed":true}}
  ```
- **Lag notice** (when a slow subscriber falls behind `buffer_capacity`):
  ```text
  event: lagged
  data: {"skipped":12}
  ```
- **Keep-alive comment:** `: keep-alive` every `keepalive_secs`.
- **Subscriber limit:** Returns `503 Service Unavailable` when `active_subscribers >= max_subscribers`. Slots are released automatically as soon as a client disconnects.
- **Graceful shutdown:** Active SSE connections close immediately when EveLog receives `SIGINT`/`SIGTERM`.

### 3.3 Client Examples

#### `curl`

```bash
# Stream all events
curl -N -H "Authorization: Bearer <YOUR_TOKEN>" \
  "http://192.168.1.8:8080/events/stream"

# Stream only door.* warnings and above
curl -N -H "Authorization: Bearer <YOUR_TOKEN>" \
  "http://192.168.1.8:8080/events/stream?type_prefix=door.&min_severity=warn"

# Stream specific events from specific devices
curl -N -H "Authorization: Bearer <YOUR_TOKEN>" \
  "http://192.168.1.8:8080/events/stream?device=esp32-door-01&type=door.open,door.closed"
```

#### Python (with auto-reconnect, using `requests` from `tools/requirements.txt`)

```python
import json
import time
import requests

URL = "http://192.168.1.8:8080/events/stream"
TOKEN = "<YOUR_TOKEN>"
PARAMS = {"type": "door.open,door.closed"}

while True:
    try:
        with requests.get(
            URL,
            params=PARAMS,
            headers={"Authorization": f"Bearer {TOKEN}"},
            stream=True,
            timeout=(5, 60),
        ) as resp:
            resp.raise_for_status()
            event_name = None
            for raw_line in resp.iter_lines(decode_unicode=True):
                if raw_line is None:
                    continue
                if raw_line.startswith(":"):
                    continue  # keep-alive comment
                if raw_line.startswith("event:"):
                    event_name = raw_line[len("event:"):].strip()
                elif raw_line.startswith("data:"):
                    payload = json.loads(raw_line[len("data:"):].strip())
                    if event_name == "lagged":
                        print(f"[WARN] skipped {payload['skipped']} events")
                    else:
                        print(f"[{event_name}] {payload['device']} -> {payload['data']}")
    except Exception as exc:
        print(f"SSE disconnected ({exc}); reconnecting in 3s...")
        time.sleep(3)
```

> **Browser note:** Standard `window.EventSource` cannot send custom `Authorization` headers. From a browser or web app, either use `fetch()` with a `ReadableStream` reader (passing `Authorization: Bearer <token>`) or place a small reverse proxy in front.

---

## 4. Option 2: Outgoing Webhooks (`[webhooks]`)

### 4.1 Configuration (`config.toml`)

```toml
[webhooks]
enabled = true             # ENV: EVELOG_WEBHOOKS_ENABLED (default: false)
queue_capacity = 256       # Shared bounded mpsc queue (must be > 0)

[[webhooks.targets]]
name = "door-alerts"       # Required, unique across targets
url = "http://192.168.1.10:9000/hook"  # Must start with http:// or https://
devices = []               # Optional exact device allowlist (empty = all)
types = ["door.open", "door.closed", "alarm.breach"]
type_prefixes = []         # Optional prefixes, e.g. ["door."]
min_severity = "warn"      # debug | info | warn | error | critical
timeout_secs = 5           # Per-attempt HTTP timeout (must be > 0)
max_retries = 2            # Retries after initial attempt (total = 1 + max_retries)
bearer_token = ""          # Optional Authorization: Bearer <token> (redacted in logs)
hmac_secret = ""           # Optional HMAC-SHA256 signing secret (redacted in logs)

# You can define as many [[webhooks.targets]] blocks as you need:
[[webhooks.targets]]
name = "power-monitor"
url = "https://automation.example.local/api/power"
type_prefixes = ["telemetry.power"]
min_severity = "info"
timeout_secs = 5
max_retries = 1
hmac_secret = "<GENERATE_WITH_OPENSSL_RAND_HEX_32>"
```

Generate secrets with:

```bash
openssl rand -hex 32
```

### 4.2 Delivery, Retries & Headers

- **Method & Body:** `POST` with `Content-Type: application/json` containing the exact `StoredEvent` JSON (`received_at_utc`, `received_at_local`, `device`, `type`, `severity`, `data`).
- **Concurrency:** Matching targets for an event are dispatched concurrently via `join_all` so one slow endpoint does not stall another fast endpoint.
- **Headers:**
  - `Authorization: Bearer <bearer_token>` *(when `bearer_token` is non-empty)*
  - `X-EveLog-Signature-256: sha256=<lowercase hex>` *(when `hmac_secret` is non-empty; computed over the exact raw request body bytes)*
- **Retry policy:**
  - Retries on **network errors**, **`429 Too Many Requests`**, and **`5xx` Server Errors**.
  - Does **not** retry other `4xx` responses (e.g., `400`, `401`, `404`).
  - Exponential backoff: `200ms`, `400ms`, `800ms`, `1.6s`, ... capped at `10s`.
- **Backpressure & Shutdown:** If `queue_capacity` fills, EveLog logs a warning and drops the outbound webhook event without affecting `POST /events` or local disk writes. On shutdown, EveLog waits up to **5 seconds** for pending deliveries before exiting.

### 4.3 Receiver Examples

#### Python Stdlib Webhook Receiver (Verifying HMAC-SHA256)

```python
import hashlib
import hmac
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

HMAC_SECRET = b"<YOUR_HMAC_SECRET>"

class HookHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)

        sig_header = self.headers.get("X-EveLog-Signature-256", "")
        expected = "sha256=" + hmac.new(HMAC_SECRET, body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig_header, expected):
            self.send_response(401)
            self.end_headers()
            return

        event = json.loads(body)
        print(f"Verified event: {event['device']} {event['type']} {event['data']}")
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9000), HookHandler).serve_forever()
```

#### Home Assistant Webhook Automation

1. In Home Assistant, create an Automation with trigger **Webhook** (e.g., ID `evelog-door`).
2. Add a target in EveLog:
   ```toml
   [[webhooks.targets]]
   name = "home-assistant-door"
   url = "http://192.168.1.10:8123/api/webhook/evelog-door"
   types = ["door.open", "door.closed", "alarm.breach"]
   min_severity = "warn"
   ```
3. Inside Home Assistant actions/conditions, read `{{ trigger.json.device }}`, `{{ trigger.json.type }}`, `{{ trigger.json.severity }}`, and `{{ trigger.json.data }}`.

#### Quick Testing with `ntfy` (Self-Hosted or LAN)

```toml
[[webhooks.targets]]
name = "ntfy-alerts"
url = "http://192.168.1.10:8085/evelog-alerts"
min_severity = "error"
```

*(Note: `ntfy` accepts raw JSON bodies cleanly; if you prefer formatted titles/text, point EveLog at a tiny relay script like the Python example above.)*

---

## 5. Option 3: MQTT Publisher (`[mqtt]`)

### 5.1 Broker Setup (Mosquitto Example on DietPi / Debian)

If you don't already have an MQTT broker (like Home Assistant's Mosquitto add-on):

```bash
# Install Mosquitto broker and CLI client
sudo apt update && sudo apt install -y mosquitto mosquitto-clients

# Create a user and password for EveLog
sudo mosquitto_passwd -c /etc/mosquitto/passwd evelog

# Configure listener and disable anonymous access
sudo tee /etc/mosquitto/conf.d/evelog.conf >/dev/null <<'EOF'
listener 1883 0.0.0.0
allow_anonymous false
password_file /etc/mosquitto/passwd
EOF

sudo systemctl enable --now mosquitto
sudo systemctl restart mosquitto
```

### 5.2 Configuration (`config.toml`)

```toml
[mqtt]
enabled = true             # ENV: EVELOG_MQTT_ENABLED (default: false)
host = "192.168.1.10"      # ENV: EVELOG_MQTT_HOST (required when enabled)
port = 1883                # ENV: EVELOG_MQTT_PORT (default: 1883; 8883 for TLS)
client_id = "evelog-pi"    # Must be unique per client on the broker
topic_prefix = "evelog"    # Must be non-empty and must not contain '+' or '#'
qos = 1                    # 0 (at most once) or 1 (at least once)
retain = false             # Set true only if new subscribers need the last message
username = "evelog"        # ENV: EVELOG_MQTT_USERNAME (optional)
password = "<MQTT_PASS>"   # ENV: EVELOG_MQTT_PASSWORD (optional, redacted in logs)
use_tls = false            # Pure-Rust rustls TLS (uses system trust roots)
queue_capacity = 256       # Bounded mpsc queue (must be > 0)
devices = []               # Optional EventFilter allowlist
types = []                 # Optional exact types
type_prefixes = []         # Optional prefixes, e.g. ["door.", "alarm."]
min_severity = "debug"     # debug | info | warn | error | critical
```

### 5.3 Topic Structure & Sanitization

EveLog publishes the full `StoredEvent` JSON to:

```text
<topic_prefix>/<sanitized_device>/<sanitized_type>
```

Examples:
- `esp32-door-01` + `door.open` → `evelog/esp32-door-01/door.open`
- `esp32-dht-01` + `telemetry.env` → `evelog/esp32-dht-01/telemetry.env`

To prevent MQTT wildcard or hierarchy injection, `/`, `+`, `#`, whitespace, and control characters in `device` or `type` are replaced with `_`, leading/trailing `_` are trimmed, and empty results become `unknown`.

### 5.4 Subscriber Examples

#### `mosquitto_sub`

```bash
# All EveLog events
mosquitto_sub -h 192.168.1.10 -u evelog -P '<MQTT_PASS>' -t 'evelog/#' -v

# Only door.open and door.closed from any device
mosquitto_sub -h 192.168.1.10 -u evelog -P '<MQTT_PASS>' \
  -t 'evelog/+/door.open' -t 'evelog/+/door.closed' -v

# TLS broker on port 8883
mosquitto_sub -h mqtt.example.com -p 8883 --capath /etc/ssl/certs \
  -u evelog -P '<MQTT_PASS>' -t 'evelog/+/alarm.breach' -v
```

#### Python (`paho-mqtt`)

```python
import json
import paho.mqtt.client as mqtt

def on_connect(client, userdata, flags, reason_code, properties=None):
    print("Connected:", reason_code)
    client.subscribe("evelog/+/door.open", qos=1)
    client.subscribe("evelog/+/door.closed", qos=1)

def on_message(client, userdata, msg):
    event = json.loads(msg.payload.decode("utf-8"))
    print(f"[{msg.topic}] {event['severity']} {event['data']}")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.username_pw_set("evelog", "<MQTT_PASS>")
client.on_connect = on_connect
client.on_message = on_message
client.connect("192.168.1.10", 1883, keepalive=60)
client.loop_forever()
```

---

## 6. Running Combinations (All 3, Any 2, Any 1, or None)

Simply toggle `enabled` independently in `/home/dietpi/evelog/config.toml` and run `sudo systemctl restart evelog`:

| Setup | `[sse]` | `[webhooks]` | `[mqtt]` |
| :--- | :--- | :--- | :--- |
| **Log-only (default)** | omitted / `enabled = false` | omitted / `enabled = false` | omitted / `enabled = false` |
| **SSE only** | `enabled = true` | `enabled = false` | `enabled = false` |
| **Webhooks only** | `enabled = false` | `enabled = true` + target(s) | `enabled = false` |
| **MQTT only** | `enabled = false` | `enabled = false` | `enabled = true` + `host` |
| **All three at once** | `enabled = true` | `enabled = true` + target(s) | `enabled = true` + `host` |

> **Tip:** You can also override the enable toggles via environment variables without editing TOML: `EVELOG_SSE_ENABLED`, `EVELOG_WEBHOOKS_ENABLED`, `EVELOG_MQTT_ENABLED`.

### End-to-End Verification Checklist

1. Restart EveLog: `sudo systemctl restart evelog`
2. Check startup logs: `sudo journalctl -u evelog -n 20 --no-pager`
   - Confirm enabled lines appear (`SSE event stream enabled`, `webhook dispatcher worker started`, `MQTT publisher worker started`).
   - Confirm all secrets show `<redacted>`.
3. Open your listener(s) (`curl -N` for SSE, receiver script for Webhooks, `mosquitto_sub` for MQTT).
4. Send a matching test event:
   ```bash
   curl -i -X POST http://192.168.1.8:8080/events \
     -H "Authorization: Bearer <YOUR_TOKEN>" \
     -H "Content-Type: application/json" \
     -d '{"device":"test-door","type":"door.open","severity":"warn","data":{"armed":true}}'
   ```
5. Verify:
   - `POST /events` returns `202 Accepted`
   - Line is persisted in `/home/dietpi/evelog/logs/events_$(date +%F).jsonl`
   - Every enabled listener receives the event immediately.

---

## 7. Security Best Practices

- **Keep secrets out of Git:** Protect `/home/dietpi/evelog/config.toml` with `chmod 600`.
- **Use per-client tokens (`[auth_tokens]`):** Give each SSE listener its own token so you can revoke one without affecting ESP32 sensors.
- **Verify webhook signatures:** Always configure `hmac_secret` and compare `X-EveLog-Signature-256` using a constant-time function (`hmac.compare_digest` in Python, `crypto.timingSafeEqual` in Node.js).
- **Restrict MQTT access:** Disable `allow_anonymous`, set strong credentials, and scope ACLs so EveLog can publish only to `evelog/#`.
- **Encrypt across untrusted networks:** EveLog serves plain HTTP on LAN. For traffic crossing untrusted networks, terminate TLS via a reverse proxy (Caddy/Nginx) for SSE/API, use `https://` URLs for webhooks, and enable `use_tls = true` on port `8883` for MQTT.

---

## 8. Troubleshooting

### General Startup Validation Errors

| Error in `journalctl -u evelog` | Cause & Fix |
| :--- | :--- |
| `sse.buffer_capacity must be greater than 0` | Set `buffer_capacity` to a positive integer (default `256`). |
| `sse.max_subscribers must be greater than 0` | Set `max_subscribers` to a positive integer (default `32`). |
| `webhooks.enabled = true requires at least one [[webhooks.targets]] entry` | Add at least one `[[webhooks.targets]]` block or set `webhooks.enabled = false`. |
| `duplicate webhook target name '...'` | Give every `[[webhooks.targets]]` entry a unique `name`. |
| `webhook target '...' url must start with http:// or https://` | Include full `http://` or `https://` scheme and hostname. |
| `mqtt.host is required when mqtt.enabled = true` | Set `host` in `[mqtt]` or `EVELOG_MQTT_HOST`. |
| `mqtt.qos must be 0 or 1` | Change `qos` to `0` or `1` (QoS `2` is not supported). |
| `mqtt.topic_prefix must be non-empty and must not contain '+' or '#'` | Remove wildcard characters from `topic_prefix`. |

### SSE Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| `404 Not Found` on `/events/stream` | `[sse].enabled` is `false` (default). Enable it and restart `evelog`. |
| `401 Unauthorized` on `/events/stream` | Missing or invalid `Authorization: Bearer <token>` header. |
| `400 Bad Request` on `/events/stream` | Invalid `min_severity` query value; use `debug`, `info`, `warn`, `error`, or `critical`. |
| `503 Service Unavailable` on `/events/stream` | Active connections reached `max_subscribers`, or server is shutting down. Close stale clients or increase `max_subscribers`. |
| Stream connects but shows no events | Check query filters (`type`, `type_prefix`, `device`, `min_severity`) — remember distinct fields combine with **AND**. |
| `event: lagged` received | Client read too slowly and missed messages in `buffer_capacity`. Process events asynchronously or increase `buffer_capacity`. |
| Connection drops through Nginx/proxy | Disable proxy buffering (`proxy_buffering off;`), set HTTP/1.1, and increase `proxy_read_timeout`. |

### Webhooks Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| `webhook returned non-success status status=401` | Receiver rejected `bearer_token` or `X-EveLog-Signature-256`. Ensure HMAC is calculated over the **exact raw body bytes** (not re-serialized JSON!). |
| `webhook returned non-success status status=404` / `400` | Wrong URL path or unexpected payload schema; EveLog intentionally does **not** retry non-`429` `4xx` errors. |
| `webhook request failed` / `exhausted retries` | Target unreachable, firewall blocked, DNS error, or exceeded `timeout_secs`. Test with `curl -v -X POST <url>` from the Pi. |
| `webhook queue full; dropping event` | Targets are consistently down/slow during bursts. Check `journalctl -u evelog -p warning`, fix target latency, or raise `webhooks.queue_capacity`. |
| TLS handshake error on `https://` target | Self-signed certificate not trusted by `rustls`. Use a valid CA cert (e.g., Let's Encrypt / internal CA). |
| No webhook fired for an event | Confirm event matched `devices`, `types`/`type_prefixes`, and `min_severity`, and check `RUST_LOG=debug`. |

### MQTT Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| `MQTT event loop error; retrying` | Broker unreachable, wrong `host`/`port`, refused connection, or auth failure. Test from the Pi with `nc -zv <host> <port>` and `mosquitto_sub`. |
| Messages never arrive on subscriber | Check topic name (`<prefix>/<device>/<type>` — remember `/`, `+`, `#`, whitespace become `_`) and verify subscriber uses matching QoS/credentials. |
| Constant disconnect/reconnect loop | Two clients share the same `client_id`! Give EveLog a unique `client_id` (e.g., `evelog-pi`). |
| `MQTT queue full; dropping event` | Broker was offline long enough to fill `mqtt.queue_capacity`. Restore broker or increase `queue_capacity`. |
| TLS connection fails on port `8883` | `use_tls = true` validates certificates against system trust roots; verify Pi clock (`timedatectl status`) and broker certificate chain. |
| Want to verify filtering & dispatch in detail | Temporarily run with `RUST_LOG=info,evelog=debug` (see foreground debug steps in `TECHNICAL.md` or your local maintenance runbook). |
