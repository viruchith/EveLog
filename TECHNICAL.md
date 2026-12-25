# EveLog Technical Documentation

Deep technical reference for **EveLog** (`evelog`): system architecture, concurrency and durability guarantees, run/deploy/maintain runbook, security model, and file-by-file implementation details with exact line citations.

> **Related Docs:** [README.md](README.md) · [LISTENERS.md](LISTENERS.md) · [CHANGELOG.md](CHANGELOG.md) · [CI Workflow](.github/workflows/ci.yml)

---

## Table of Contents

1. [System Architecture](#1-system-architecture)
2. [Concurrency, Backpressure & Shutdown](#2-concurrency-backpressure--shutdown)
3. [Storage, Rotation, Retention & Security](#3-storage-rotation-retention--security)
4. [Run, Deploy & Maintain Guide](#4-run-deploy--maintain-guide)
5. [File-by-File Implementation Details & Citations](#5-file-by-file-implementation-details--citations)
6. [Extending EveLog](#6-extending-evelog)

---

## 1. System Architecture

EveLog separates asynchronous network ingestion from sequential disk persistence using a single-writer actor model. No mutexes or file locks are required around log writes.

```mermaid
flowchart LR
    Clients["ESP32 / LAN Clients"] -->|"POST /events (Bearer token)"| Auth["require_bearer_auth"]
    Clients -->|"GET /health"| Health["health_check"]
    Auth --> Limit["DefaultBodyLimit"]
    Limit --> Parse["JSON parse + IncomingEvent::validate"]
    Parse -->|"try_send (bounded mpsc)"| Writer["WriterActor (single task)"]
    Writer -->|"append + flush"| JSONL["events_YYYY-MM-DD.jsonl"]
    Writer -->|"optional telemetry.env"| CSV["telemetry_YYYY-MM-DD.csv"]
    Pruner["run_retention_loop"] -->|"startup + interval"| Dir["log_dir"]
    JSONL --> Dir
    CSV --> Dir
```

### Request Lifecycle (`POST /events`)

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Auth Middleware
    participant H as ingest_event Handler
    participant Q as Bounded mpsc Channel
    participant W as WriterActor
    participant D as Persistent Disk

    C->>A: POST /events + Authorization: Bearer <token>
    alt Missing/invalid token
        A-->>C: 401 Unauthorized
    else Authorized
        A->>H: Forward request
        alt Body > max_body_bytes
            H-->>C: 413 Payload Too Large
        else Malformed JSON / validation error
            H-->>C: 400 Bad Request
        else Valid IncomingEvent
            H->>H: Stamp received_at_utc & received_at_local
            H->>Q: try_send(StoredEvent)
            alt Queue full or closed
                H-->>C: 503 Service Unavailable
            else Enqueued
                H-->>C: 202 Accepted
                Q->>W: recv()
                W->>D: Write JSONL line + flush()
                opt csv_mirror_enabled && type == "telemetry.env"
                    W->>D: Write CSV header (if empty) + row + flush()
                end
            end
        end
    end
```

---

## 2. Concurrency, Backpressure & Shutdown

- **Non-blocking ingestion:** `ingest_event` calls `state.tx.try_send(stored)` instead of `.send().await` ([src/api.rs#L112-L136](src/api.rs#L112-L136)). Under SD card stalls or traffic bursts, Tokio worker threads never block and memory remains strictly bounded by `queue_capacity * size_of::<StoredEvent>()`.
- **Single-writer ordering:** Only `WriterActor` holds write handles to `events_YYYY-MM-DD.jsonl`, `telemetry_YYYY-MM-DD.csv`, and any configured `telemetry_<slug>_YYYY-MM-DD.csv` mirrors ([src/writer.rs#L66-L73](src/writer.rs#L66-L73)), preventing interleaved or torn lines.
- **Fault recovery:** If a write fails (e.g., transient I/O error), `WriterActor::run` logs the error and clears cached handles so subsequent events reopen files cleanly ([src/writer.rs#L126-L141](src/writer.rs#L126-L141)).
- **Graceful shutdown sequence:**
  1. `shutdown_signal()` awaits `SIGINT` or Unix `SIGTERM` ([src/main.rs#L162-L189](src/main.rs#L162-L189)).
  2. `axum::serve(...).with_graceful_shutdown(...)` stops accepting new connections and finishes active handlers ([src/main.rs#L135-L137](src/main.rs#L135-L137)).
  3. Dropping the router drops the last `mpsc::Sender<StoredEvent>`, closing the channel.
  4. `WriterActor::run` drains every buffered event until `recv()` returns `None`, flushes all open JSONL/CSV handles, and exits ([src/writer.rs#L124-L169](src/writer.rs#L124-L169)).
  5. `shutdown_tx.send(true)` immediately wakes `run_retention_loop` via `tokio::sync::watch` ([src/main.rs#L145](src/main.rs#L145), [src/retention.rs#L141-L150](src/retention.rs#L141-L150)).
  6. `main()` awaits both background task handles before returning `ExitCode::SUCCESS` ([src/main.rs#L147-L159](src/main.rs#L147-L159)).

---

## 3. Storage, Rotation, Retention & Security

### RAMlog Avoidance (DietPi)
DietPi commonly mounts `/var/log` and `/tmp` in RAM (`tmpfs`). Writing event history there causes silent loss on reboot or power cut. EveLog defaults `log_dir` to `/home/dietpi/evelog/logs` ([src/config.rs#L12](src/config.rs#L12)), creates it with `create_dir_all`, and verifies writability via a temporary probe file before binding the TCP listener ([src/config.rs#L368-L390](src/config.rs#L368-L390)).

### Daily Rotation & CSV Mirroring
- Active day (`YYYY-MM-DD`) is parsed from `event.received_at_local` (falling back to `Local::now()`), keeping pre-midnight events in the day file matching their receipt timestamp ([src/writer.rs#L221-L229](src/writer.rs#L221-L229)).
- JSONL lines are flushed immediately after every write ([src/writer.rs#L179-L182](src/writer.rs#L179-L182)).
- When `csv_mirror_enabled` is `true` and `event.event_type == "telemetry.env"`, EveLog appends an RFC 4180-escaped row (`timestamp,device,temp_c,humidity_pct`) to `telemetry_YYYY-MM-DD.csv`, emitting the header only when the file length is `0` ([src/writer.rs#L184-L192](src/writer.rs#L184-L192), [src/writer.rs#L256-L285](src/writer.rs#L256-L285)).
- Additional event types configured under `[csv_mirrors]` are written to `telemetry_<slug>_YYYY-MM-DD.csv` with header `timestamp,device,<fields...>`, reusing the same handle rotation, header-once, and RFC 4180 escaping helpers ([src/writer.rs#L194-L207](src/writer.rs#L194-L207), [src/writer.rs#L301-L330](src/writer.rs#L301-L330)).

### Filename-Based Retention
- Runs once immediately on startup and every `prune_interval_secs` thereafter ([src/retention.rs#L119-L150](src/retention.rs#L119-L150)).
- Matches **only** `events_YYYY-MM-DD.jsonl`, `telemetry_YYYY-MM-DD.csv`, and `telemetry_<slug>_YYYY-MM-DD.csv` (where `<slug>` is 1..=32 ASCII `[a-z0-9-]+`, no leading/trailing `-`) with strict 10-byte ASCII `YYYY-MM-DD` validation ([src/retention.rs#L22-L64](src/retention.rs#L22-L64)).
- Compares parsed filename dates strictly (`file_date < today - retention_days`), never `mtime`, and ignores directories and unrelated files ([src/retention.rs#L68-L115](src/retention.rs#L68-L115)).
- Uses checked date arithmetic so very large `retention_days` values cannot overflow or panic ([src/retention.rs#L75-L85](src/retention.rs#L75-L85)).

### Security Controls
- Exact `"Bearer "` prefix matching and constant-time comparison with `subtle::ConstantTimeEq` across every configured token without early exit ([src/auth.rs#L44-L72](src/auth.rs#L44-L72)).
- Supports single `auth_token` and/or named `[auth_tokens]` (`EVELOG_AUTH_TOKENS`) with **no binding** to the JSON payload's `device` field, enabling independent per-client rotation and revocation ([src/config.rs#L28-L31](src/config.rs#L28-L31), [src/config.rs#L211-L220](src/config.rs#L211-L220)).
- Middleware executes *outside* `DefaultBodyLimit` so unauthenticated requests are rejected with `401` before reading bodies ([src/api.rs#L48-L61](src/api.rs#L48-L61)).
- Token values are never logged; `ClientToken` and `Config` implement custom `Debug` formatters printing `"<redacted>"` ([src/auth.rs#L30-L37](src/auth.rs#L30-L37), [src/config.rs#L63-L91](src/config.rs#L63-L91)).
- Hardened `systemd` unit runs unprivileged as `dietpi`, with `NoNewPrivileges=true`, `PrivateTmp=true`, `ProtectSystem=strict`, and write access restricted to `ReadWritePaths=/home/dietpi/evelog/logs` ([deploy/evelog.service#L6-L16](deploy/evelog.service#L6-L16)).

---

## 4. Run, Deploy & Maintain Guide

### 4.1 Running Locally (Development)

```bash
# Quick run via environment variables (no config file needed)
EVELOG_AUTH_TOKEN="dev-secret-token" \
EVELOG_LOG_DIR="./logs" \
EVELOG_BIND_ADDR="127.0.0.1:8080" \
RUST_LOG="info,evelog=debug" \
cargo run
```

```bash
# Run using an explicit TOML config file
cp config.example.toml config.toml
cargo run -- --config ./config.toml
```

Verify with the smoke-test script (see [README.md#python-smoke-test-tooling](README.md#python-smoke-test-tooling)) or `curl` (see [README.md#api-reference](README.md#api-reference)).

### 4.2 Building & Cross-Compiling

```bash
# Native release build
cargo build --release --locked

# Raspberry Pi 2B (ARMv7) cross-compile (requires zig & cargo-zigbuild)
./deploy/cross-compile.sh
# Output: target/armv7-unknown-linux-gnueabihf/release/evelog
```

### 4.3 Deploying to DietPi (`systemd`)

```bash
# 1. Create persistent directories on the Pi
ssh dietpi@<pi-ip> "mkdir -p /home/dietpi/evelog/logs"

# 2. Copy binary, config template, and systemd unit
scp target/armv7-unknown-linux-gnueabihf/release/evelog dietpi@<pi-ip>:/tmp/evelog
scp config.example.toml dietpi@<pi-ip>:/home/dietpi/evelog/config.toml
scp deploy/evelog.service dietpi@<pi-ip>:/tmp/evelog.service

# 3. Generate a strong secret token on the Pi and paste it into config.toml
ssh dietpi@<pi-ip> "openssl rand -hex 32"
ssh dietpi@<pi-ip> "nano /home/dietpi/evelog/config.toml"

# 4. Install and start the service
ssh dietpi@<pi-ip> "
  sudo mv /tmp/evelog /usr/local/bin/evelog &&
  sudo chmod 755 /usr/local/bin/evelog &&
  chmod 600 /home/dietpi/evelog/config.toml &&
  sudo mv /tmp/evelog.service /etc/systemd/system/evelog.service &&
  sudo systemctl daemon-reload &&
  sudo systemctl enable --now evelog
"
```

### 4.4 Operations & Maintenance

| Task | Command |
| :--- | :--- |
| Check service status | `sudo systemctl status evelog` |
| Tail structured logs | `sudo journalctl -u evelog -f` |
| View logs since last boot | `sudo journalctl -u evelog -b` |
| Health check | `curl -sf http://127.0.0.1:8080/health \| jq` |
| Restart after config change | `sudo systemctl restart evelog` |
| Check disk usage of logs | `du -sh /home/dietpi/evelog/logs && ls -lh /home/dietpi/evelog/logs` |
| Verify persistent mount (not RAMlog) | `df -Th /home/dietpi/evelog/logs` (should show `ext4`, not `tmpfs`) |

#### Zero-Downtime-Style Binary Upgrade

```bash
./deploy/cross-compile.sh
scp target/armv7-unknown-linux-gnueabihf/release/evelog dietpi@<pi-ip>:/tmp/evelog.new
ssh dietpi@<pi-ip> "
  sudo install -m 755 /tmp/evelog.new /usr/local/bin/evelog &&
  rm /tmp/evelog.new &&
  sudo systemctl restart evelog &&
  sudo systemctl is-active evelog
"
```

`systemctl restart` sends `SIGTERM`, triggering graceful queue drain and file flush before the new binary starts.

#### Backup & Token Rotation
- **Backup logs:** `rsync -avz dietpi@<pi-ip>:/home/dietpi/evelog/logs/ ./backups/evelog/`
- **Rotate Bearer token:** update `auth_token` in `/home/dietpi/evelog/config.toml`, run `sudo systemctl restart evelog`, and update client firmware/configs. (EveLog validates against a single active token per process.)

#### Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| Exit code 1: `auth_token is required` | Set non-empty `auth_token` in `config.toml` or `EVELOG_AUTH_TOKEN`. |
| Exit code 1: `log_dir ... is not writable` | Ensure `dietpi:dietpi` owns `log_dir` and matches `ReadWritePaths` in `deploy/evelog.service`. |
| `401 Unauthorized` on valid client | Verify exact `"Bearer <token>"` prefix (case-sensitive) with no trailing newline/whitespace. |
| `413 Payload Too Large` | Increase `max_body_bytes` (default `65536`) or trim payload size. |
| `503 Service Unavailable` | SD card stall or burst filled `queue_capacity`; inspect `journalctl -u evelog` for I/O errors and consider increasing `queue_capacity`. |
| Logs missing after reboot | Confirm `df -Th /home/dietpi/evelog/logs` is persistent storage and not `tmpfs`. |

---

## 5. File-by-File Implementation Details & Citations

### Crate & CI Configuration

| File | Purpose & Key Citations |
| :--- | :--- |
| [Cargo.toml](Cargo.toml) | Defines package `evelog` v`0.4.0` (`GPL-3.0-only`, 2021 edition), author & homepage metadata (`Viruchith Ganesan`, `viruchith.com`, `contact@viruchith.com`), SEO metadata (`keywords`, `categories`, `repository`) ([Cargo.toml#L1-L11](Cargo.toml#L1-L11)), pure-Rust runtime deps (`axum`, `tokio`, `reqwest` with `rustls-tls`, `hmac`, `sha2`, `hex`, `rumqttc` with `use-rustls`) ([Cargo.toml#L13-L28](Cargo.toml#L13-L28)), and test deps ([Cargo.toml#L30-L33](Cargo.toml#L30-L33)). |
| [LICENSE](LICENSE) | Verbatim GNU General Public License v3.0 text (`GPL-3.0-only`) ([LICENSE#L1-L674](LICENSE#L1-L674)). |
| [config.example.toml](config.example.toml) | Documented TOML template covering all config keys including `[auth_tokens]`, `[csv_mirrors]`, `[sse]`, `[webhooks]` / `[[webhooks.targets]]`, and `[mqtt]` ([config.example.toml#L1-L95](config.example.toml#L1-L95)). |
| [.github/workflows/ci.yml](.github/workflows/ci.yml) | GitHub Actions workflow using SHA-pinned actions to run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, `cargo build --release --locked`, shell/Python syntax checks, and Semgrep static analysis (`--error --metrics=off`) ([.github/workflows/ci.yml#L1-L73](.github/workflows/ci.yml#L1-L73)). |

### Library & Binary Sources (`src/`)

#### [src/lib.rs](src/lib.rs)
Exposes `api`, `auth`, `config`, `filter`, `models`, `mqtt`, `retention`, `sse`, `webhooks`, and `writer` as library modules ([src/lib.rs#L1-L10](src/lib.rs#L1-L10)) so integration tests in `tests/` can construct routers and workers directly without spawning subprocesses.

#### [src/filter.rs](src/filter.rs)
Shared `EventFilter` matching helper (`devices`, `types`, `type_prefixes`, `min_severity`; OR within lists, AND across fields), `parse_severity`, `parse_csv_list`, and 6 unit tests ([src/filter.rs#L1-L161](src/filter.rs#L1-L161)).

#### [src/sse.rs](src/sse.rs)
Optional `SseHub` (bounded `broadcast` ring buffer, atomic `max_subscribers` cap with RAII `SubscriberGuard`, clean `watch` shutdown), `SseQuery`, authenticated `GET /events/stream` handler emitting `event: <type>` frames and `event: lagged` notices, plus 3 unit tests ([src/sse.rs#L1-L275](src/sse.rs#L1-L275)).

#### [src/webhooks.rs](src/webhooks.rs)
Optional outbound HTTP webhook fan-out (`WebhookTarget` with redacted `Debug`, non-blocking `WebhookDispatcher`, `sign_payload` HMAC-SHA256 `X-EveLog-Signature-256`, `WebhookWorker` using concurrent `join_all` with retries/exponential backoff on network/`429`/`5xx`), plus 2 unit tests ([src/webhooks.rs#L1-L233](src/webhooks.rs#L1-L233)).

#### [src/mqtt.rs](src/mqtt.rs)
Optional `MqttPublisher` (non-blocking `try_send`), `sanitize_topic_segment` (blocks `/`, `+`, `#`, whitespace, control chars), `format_topic` (`<prefix>/<device>/<type>`), `MqttWorker` using `rumqttc` with pure-Rust `rustls` TLS and automatic reconnect loop, plus 2 unit tests ([src/mqtt.rs#L1-L201](src/mqtt.rs#L1-L201)).

#### [src/config.rs](src/config.rs)
- Defaults and constants: `DEFAULT_CONFIG_PATH`, `DEFAULT_BIND_ADDR`, `DEFAULT_LOG_DIR` (`/home/dietpi/evelog/logs`), `DEFAULT_RETENTION_DAYS` (`35`), `DEFAULT_QUEUE_CAPACITY` (`1024`), `DEFAULT_MAX_BODY_BYTES` (`65_536`), `DEFAULT_CSV_MIRROR_ENABLED` (`true`), `DEFAULT_PRUNE_INTERVAL_SECS` (`3600`), `DEFAULT_TOKEN_LABEL` (`"default"`), `MAX_CSV_MIRROR_SLUG_LEN` (`32`) ([src/config.rs#L10-L19](src/config.rs#L10-L19)).
- `Config` struct with `serde` defaults including `auth_token`, `auth_tokens: BTreeMap<String, String>`, and `csv_mirrors: BTreeMap<String, Vec<String>>` ([src/config.rs#L22-L43](src/config.rs#L22-L43)), `Default` impl ([src/config.rs#L45-L60](src/config.rs#L45-L60)), and redacted `Debug` impl hiding all token values while showing configured labels ([src/config.rs#L63-L91](src/config.rs#L63-L91)).
- `Config::load` / `load_with_env`: distinguishes explicit `--config` (missing file is an error) from default `config.toml` (missing file falls back to defaults + env overrides) ([src/config.rs#L138-L174](src/config.rs#L138-L174)).
- `apply_env_overrides`: parses all 9 `EVELOG_*` variables including comma-separated `EVELOG_AUTH_TOKENS` (`label=token`) ([src/config.rs#L176-L208](src/config.rs#L176-L208), [src/config.rs#L421-L471](src/config.rs#L421-L471)).
- `resolved_auth_tokens` & `resolved_csv_mirrors` / `csv_mirror_slug`: flatten auth tokens and compile sanitized `[a-z0-9-]+` CSV mirror rules ([src/config.rs#L211-L238](src/config.rs#L211-L238), [src/config.rs#L397-L419](src/config.rs#L397-L419)).
- `validate`: enforces auth token rules, validates `[csv_mirrors]` (length, conflict with `telemetry.env`, unique slugs, non-empty/non-reserved/non-duplicate CSV fields), and rejects zero-valued capacities/intervals ([src/config.rs#L240-L366](src/config.rs#L240-L366)).
- `ensure_log_dir_writable`: creates `log_dir` and creates/removes `.evelog-write-probe-<pid>` ([src/config.rs#L368-L390](src/config.rs#L368-L390)).
- 18 unit tests covering auth tokens, duplicates, env overrides, secret redaction, CSV mirror slug sanitization, parsing, conflicts, field validation, explicit missing file, and directory creation, plus unit tests for `sse`, `webhooks`, and `mqtt` configs ([src/config.rs#L1-L1450](src/config.rs#L1-L1450)).

#### [src/models.rs](src/models.rs)
- Constants: `MAX_IDENTIFIER_LEN = 64` and `TELEMETRY_EVENT_TYPE = "telemetry.env"` ([src/models.rs#L6-L7](src/models.rs#L6-L7)).
- `Severity` enum (`debug`, `info` default, `warn`, `error`, `critical`) ([src/models.rs#L11-L18](src/models.rs#L11-L18)).
- `IncomingEvent` struct with serde rename `"type" -> event_type`, default severity `info`, and default `data = {}` ([src/models.rs#L21-L33](src/models.rs#L21-L33)).
- `IncomingEvent::validate`: rejects empty/whitespace or >64 char `device` and `type` values ([src/models.rs#L46-L70](src/models.rs#L46-L70)).
- `StoredEvent` and RFC 3339 millisecond timestamp constructors (`from_incoming_now`, `from_incoming`) ([src/models.rs#L73-L104](src/models.rs#L73-L104)).
- Response envelopes: `AcceptedResponse`, `ErrorResponse`, and `HealthResponse` ([src/models.rs#L107-L142](src/models.rs#L107-L142)).
- Unit tests verifying defaults, full deserialization, missing/invalid fields, length bounds, and RFC 3339 formatting ([src/models.rs#L144-L251](src/models.rs#L144-L251)).

#### [src/auth.rs](src/auth.rs)
- `ClientToken` (with redacted `Debug` impl) and `AuthenticatedClient` request extension ([src/auth.rs#L15-L41](src/auth.rs#L15-L41)).
- `extract_bearer_token`: requires exact `"Bearer "` prefix and non-empty token ([src/auth.rs#L44-L50](src/auth.rs#L44-L50)).
- `verify_token`: rejects empty expected tokens and compares bytes with `subtle::ConstantTimeEq` ([src/auth.rs#L53-L58](src/auth.rs#L53-L58)).
- `match_token`: evaluates every configured token without early exit and returns the matched label regardless of payload `device` ([src/auth.rs#L63-L72](src/auth.rs#L63-L72)).
- `require_bearer_auth`: Axum middleware attaching `AuthenticatedClient` on match or returning JSON `401 Unauthorized` without logging token values ([src/auth.rs#L78-L102](src/auth.rs#L78-L102)).
- 8 unit tests for exact match, wrong token, missing/wrong prefix, empty expected token, unbound multi-token matching, unknown tokens, empty list, and debug redaction ([src/auth.rs#L104-L169](src/auth.rs#L104-L169)).

#### [src/api.rs](src/api.rs)
Holds `AppState` (`tx`, `auth_tokens`, `started_at`, `queue_capacity`, optional `sse`, `webhooks`, `mqtt`), mounts `/events/stream` only when SSE is enabled, runs `require_bearer_auth` outside `DefaultBodyLimit`, and fans out `Arc<StoredEvent>` only after `writer.try_send` succeeds ([src/api.rs#L1-L182](src/api.rs#L1-L182)).

#### [src/writer.rs](src/writer.rs)
- `CSV_HEADER`, `CsvMirrorRule` (header & path helpers), `OpenDailyFile`, and `CsvMirrorState` ([src/writer.rs#L11-L61](src/writer.rs#L11-L61)).
- `WriterActor::new` (backward-compatible) and `WriterActor::with_csv_mirrors` ([src/writer.rs#L66-L115](src/writer.rs#L66-L115)).
- `WriterActor::run`: loops over `rx.recv().await`, recovers from transient write errors by clearing all cached handles, and flushes all open JSONL/CSV files on shutdown ([src/writer.rs#L117-L169](src/writer.rs#L117-L169)).
- `WriterActor::write_event`: appends JSONL line, legacy `telemetry.env` CSV row, and any matching `[csv_mirrors]` CSV row, flushing each immediately ([src/writer.rs#L171-L210](src/writer.rs#L171-L210)).
- Path helpers (`events_jsonl_path`, `telemetry_csv_path`), local-date extraction, and `ensure_open_jsonl` / `ensure_open_csv_with_header` ([src/writer.rs#L213-L285](src/writer.rs#L213-L285)).
- `format_csv_row`, `format_csv_row_for_fields`, `extract_csv_value`, and RFC 4180 `escape_csv_field` ([src/writer.rs#L288-L330](src/writer.rs#L288-L330)).
- 3 unit tests for legacy CSV formatting, escaping, and custom mirror headers/rows ([src/writer.rs#L332-L405](src/writer.rs#L332-L405)).

#### [src/retention.rs](src/retention.rs)
- `PruneReport` struct tracking deleted paths, kept count, and ignored count ([src/retention.rs#L10-L15](src/retention.rs#L10-L15)).
- `parse_log_file_date`, `is_valid_mirror_slug`, and `is_strict_iso_date`: accept `events_YYYY-MM-DD.jsonl`, `telemetry_YYYY-MM-DD.csv`, and `telemetry_<slug>_YYYY-MM-DD.csv` (strict 1..=32 `[a-z0-9-]+` slug, exact 10-byte ASCII `YYYY-MM-DD` date) ([src/retention.rs#L22-L64](src/retention.rs#L22-L64)).
- `prune_expired_logs`: computes overflow-safe cutoff date and removes only regular files strictly older than `today - retention_days` ([src/retention.rs#L68-L115](src/retention.rs#L68-L115)).
- `run_retention_loop` & `run_once`: execute immediately on startup, skip duplicate first interval tick, loop on `tokio::select!` with `shutdown.changed()` ([src/retention.rs#L119-L175](src/retention.rs#L119-L175)).
- Unit tests for legacy & custom mirror filenames and rejection of invalid/traversal/unrelated filenames ([src/retention.rs#L177-L219](src/retention.rs#L177-L219)).

#### [src/main.rs](src/main.rs)
CLI parser, config/storage init, listener bind, writer & retention spawns, independent optional spawns for SSE (`SseHub`), Webhooks (`WebhookWorker`), and MQTT (`MqttWorker`), graceful shutdown with bounded 5s drain timeouts for webhook/MQTT workers, and `SIGINT`/`SIGTERM` signal handler ([src/main.rs#L1-L250](src/main.rs#L1-L250)).

### Integration Tests (`tests/`)

| File | Coverage & Citations |
| :--- | :--- |
| [tests/api_tests.rs](tests/api_tests.rs) | 11 end-to-end HTTP tests via `tower::ServiceExt::oneshot`: `health_returns_ok_without_auth` ([L45](tests/api_tests.rs#L45)), missing auth `401` ([L65](tests/api_tests.rs#L65)), wrong token `401` ([L81](tests/api_tests.rs#L81)), valid JSONL persistence ([L98](tests/api_tests.rs#L98)), telemetry CSV single-header mirroring ([L144](tests/api_tests.rs#L144)), invalid JSON `400` ([L190](tests/api_tests.rs#L190)), validation error `400` ([L207](tests/api_tests.rs#L207)), oversized body `413` ([L224](tests/api_tests.rs#L224)), queue-full `503` ([L246](tests/api_tests.rs#L246)), unbound multi-token auth ([L284](tests/api_tests.rs#L284)), and independent token revocation ([L350](tests/api_tests.rs#L350)). |
| [tests/rotation_tests.rs](tests/rotation_tests.rs) | 6 storage tests: deterministic retention boundary (`35` vs `36` days) + unrelated file preservation ([L13](tests/rotation_tests.rs#L13)), current-local-date prune ([L58](tests/rotation_tests.rs#L58)), daily JSONL/CSV rotation across midnight ([L78](tests/rotation_tests.rs#L78)), disabled CSV mirroring ([L119](tests/rotation_tests.rs#L119)), multi-type custom CSV mirrors with legacy `telemetry.env` untouched ([L142](tests/rotation_tests.rs#L142)), and custom mirror retention pruning ([L253](tests/rotation_tests.rs#L253)). |
| [tests/sse_tests.rs](tests/sse_tests.rs) | 6 SSE integration tests: `404` when disabled, `401` auth enforcement, `400` bad `min_severity`, filtered live streaming + shutdown close, no phantom broadcast on `503`, and `max_subscribers` + `lagged` notice + slot release ([tests/sse_tests.rs#L1-L235](tests/sse_tests.rs#L1-L235)). |
| [tests/fanout_tests.rs](tests/fanout_tests.rs) | 2 multi-sink integration tests: live mock webhook server verifying filtering, Bearer header, HMAC-SHA256 signature, and retry on `500`; and all 3 fan-out modes operating simultaneously with writer persistence ([tests/fanout_tests.rs#L1-L209](tests/fanout_tests.rs#L1-L209)). |

### Tooling & Deployment (`tools/`, `deploy/`)

| File | Purpose & Citations |
| :--- | :--- |
| [tools/requirements.txt](tools/requirements.txt) | Pins `requests>=2.31.0` ([tools/requirements.txt#L1](tools/requirements.txt#L1)). |
| [tools/setup_venv.sh](tools/setup_venv.sh) | Creates `tools/.venv` and installs requirements ([tools/setup_venv.sh#L1-L7](tools/setup_venv.sh#L1-L7)). |
| [tools/send_test_event.py](tools/send_test_event.py) | CLI payload simulator accepting `--url`, `--token`, `--device`, `--type`, `--severity`, `--data`, and `--timeout` ([tools/send_test_event.py#L1-L95](tools/send_test_event.py#L1-L95)). |
| [deploy/cross-compile.sh](deploy/cross-compile.sh) | Adds `armv7-unknown-linux-gnueabihf` target and runs `cargo zigbuild --release` ([deploy/cross-compile.sh#L1-L5](deploy/cross-compile.sh#L1-L5)). |
| [deploy/evelog.service](deploy/evelog.service) | Hardened `systemd` unit running `/usr/local/bin/evelog --config /home/dietpi/evelog/config.toml` as `dietpi` ([deploy/evelog.service#L1-L19](deploy/evelog.service#L1-L19)). |

---

## 6. Extending EveLog

- **New event types:** Any validated `type` (1–64 chars) is accepted automatically and written to `events_YYYY-MM-DD.jsonl` with no code changes.
- **New telemetry CSV mirrors:** Add an entry under `[csv_mirrors]` in `config.toml` (e.g., `"telemetry.power" = ["voltage_v", "current_a"]`) and restart `evelog` — no recompile needed. EveLog writes `telemetry_<slug>_YYYY-MM-DD.csv` and prunes expired files automatically.
- **Additional output sinks:** For durable local sinks (e.g., SQLite), integrate directly inside `WriterActor`. For network sinks (e.g., MQTT/webhooks), fan out via a second bounded `mpsc` channel and independent task so network latency never stalls disk writes.
