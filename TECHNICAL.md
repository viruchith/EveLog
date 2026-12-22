# EveLog Technical Documentation

Deep technical reference for **EveLog** (`evelog`): system architecture, concurrency and durability guarantees, run/deploy/maintain runbook, security model, and file-by-file implementation details with exact line citations.

> **Related Docs:** [README.md](README.md) · [CHANGELOG.md](CHANGELOG.md) · [CI Workflow](.github/workflows/ci.yml)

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

- **Non-blocking ingestion:** `ingest_event` calls `state.tx.try_send(stored)` instead of `.send().await` ([src/api.rs#L94-L114](src/api.rs#L94-L114)). Under SD card stalls or traffic bursts, Tokio worker threads never block and memory remains strictly bounded by `queue_capacity * size_of::<StoredEvent>()`.
- **Single-writer ordering:** Only `WriterActor` holds write handles to `events_YYYY-MM-DD.jsonl` and `telemetry_YYYY-MM-DD.csv` ([src/writer.rs#L20-L26](src/writer.rs#L20-L26)), preventing interleaved or torn lines.
- **Fault recovery:** If a write fails (e.g., transient I/O error), `WriterActor::run` logs the error and clears cached handles so subsequent events reopen files cleanly ([src/writer.rs#L46-L57](src/writer.rs#L46-L57)).
- **Graceful shutdown sequence:**
  1. `shutdown_signal()` awaits `SIGINT` or Unix `SIGTERM` ([src/main.rs#L153-L180](src/main.rs#L153-L180)).
  2. `axum::serve(...).with_graceful_shutdown(...)` stops accepting new connections and finishes active handlers ([src/main.rs#L126-L128](src/main.rs#L126-L128)).
  3. Dropping the router drops the last `mpsc::Sender<StoredEvent>`, closing the channel.
  4. `WriterActor::run` drains every buffered event until `recv()` returns `None`, flushes both file handles, and exits ([src/writer.rs#L45-L76](src/writer.rs#L45-L76)).
  5. `shutdown_tx.send(true)` immediately wakes `run_retention_loop` via `tokio::sync::watch` ([src/main.rs#L136](src/main.rs#L136), [src/retention.rs#L118-L127](src/retention.rs#L118-L127)).
  6. `main()` awaits both background task handles before returning `ExitCode::SUCCESS` ([src/main.rs#L138-L150](src/main.rs#L138-L150)).

---

## 3. Storage, Rotation, Retention & Security

### RAMlog Avoidance (DietPi)
DietPi commonly mounts `/var/log` and `/tmp` in RAM (`tmpfs`). Writing event history there causes silent loss on reboot or power cut. EveLog defaults `log_dir` to `/home/dietpi/evelog/logs` ([src/config.rs#L9](src/config.rs#L9)), creates it with `create_dir_all`, and verifies writability via a temporary probe file before binding the TCP listener ([src/config.rs#L211-L233](src/config.rs#L211-L233)).

### Daily Rotation & CSV Mirroring
- Active day (`YYYY-MM-DD`) is parsed from `event.received_at_local` (falling back to `Local::now()`), keeping pre-midnight events in the day file matching their receipt timestamp ([src/writer.rs#L117-L125](src/writer.rs#L117-L125)).
- JSONL lines are flushed immediately after every write ([src/writer.rs#L87-L90](src/writer.rs#L87-L90)).
- When `csv_mirror_enabled` is `true` and `event.event_type == "telemetry.env"`, EveLog also appends an RFC 4180-escaped row (`timestamp,device,temp_c,humidity_pct`) to `telemetry_YYYY-MM-DD.csv`, emitting the header only when the file length is `0` ([src/writer.rs#L152-L211](src/writer.rs#L152-L211)).

### Filename-Based Retention
- Runs once immediately on startup and every `prune_interval_secs` thereafter ([src/retention.rs#L109-L128](src/retention.rs#L109-L128)).
- Matches **only** `events_YYYY-MM-DD.jsonl` and `telemetry_YYYY-MM-DD.csv` with strict 10-byte ASCII `YYYY-MM-DD` validation ([src/retention.rs#L20-L42](src/retention.rs#L20-L42)).
- Compares parsed filename dates strictly (`file_date < today - retention_days`), never `mtime`, and ignores directories and unrelated files ([src/retention.rs#L47-L92](src/retention.rs#L47-L92)).
- Uses checked date arithmetic so very large `retention_days` values cannot overflow or panic ([src/retention.rs#L54-L63](src/retention.rs#L54-L63)).

### Security Controls
- Exact `"Bearer "` prefix matching and constant-time comparison with `subtle::ConstantTimeEq` ([src/auth.rs#L10-L27](src/auth.rs#L10-L27)).
- Middleware executes *outside* `DefaultBodyLimit` so unauthenticated requests are rejected with `401` before reading bodies ([src/api.rs#L35-L42](src/api.rs#L35-L42)).
- Token values are never logged; `Config`'s custom `Debug` impl prints `"<redacted>"` ([src/config.rs#L52-L65](src/config.rs#L52-L65)).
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
| [Cargo.toml](Cargo.toml) | Defines package `evelog` v`0.1.0` (`GPL-3.0-only`, 2021 edition), author & homepage metadata (`Viruchith Ganesan`, `viruchith.com`, `contact@viruchith.com`), SEO metadata (`keywords`, `categories`, `repository`) ([Cargo.toml#L1-L11](Cargo.toml#L1-L11)), minimal runtime deps including `tokio` with `io-util` for `AsyncWriteExt` ([Cargo.toml#L13-L22](Cargo.toml#L13-L22)), and test deps (`tower`, `http-body-util`, `tempfile`) ([Cargo.toml#L24-L27](Cargo.toml#L24-L27)). |
| [LICENSE](LICENSE) | Verbatim GNU General Public License v3.0 text (`GPL-3.0-only`) ([LICENSE#L1-L674](LICENSE#L1-L674)). |
| [config.example.toml](config.example.toml) | Documented TOML template covering all 8 config keys and corresponding `EVELOG_*` env overrides ([config.example.toml#L1-L29](config.example.toml#L1-L29)). |
| [.github/workflows/ci.yml](.github/workflows/ci.yml) | GitHub Actions workflow running `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, `cargo build --release --locked`, and shell/Python syntax checks on pushes and PRs to `main` ([.github/workflows/ci.yml#L1-L47](.github/workflows/ci.yml#L1-L47)). |

### Library & Binary Sources (`src/`)

#### [src/lib.rs](src/lib.rs)
Exposes `api`, `auth`, `config`, `models`, `retention`, and `writer` as library modules ([src/lib.rs#L1-L6](src/lib.rs#L1-L6)) so integration tests in `tests/` can construct routers and actors directly without spawning subprocesses.

#### [src/config.rs](src/config.rs)
- Defaults and constants: `DEFAULT_CONFIG_PATH`, `DEFAULT_BIND_ADDR`, `DEFAULT_LOG_DIR` (`/home/dietpi/evelog/logs`), `DEFAULT_RETENTION_DAYS` (`35`), `DEFAULT_QUEUE_CAPACITY` (`1024`), `DEFAULT_MAX_BODY_BYTES` (`65_536`), `DEFAULT_CSV_MIRROR_ENABLED` (`true`), `DEFAULT_PRUNE_INTERVAL_SECS` (`3600`) ([src/config.rs#L7-L14](src/config.rs#L7-L14)).
- `Config` struct with `serde` defaults ([src/config.rs#L17-L34](src/config.rs#L17-L34)), `Default` impl ([src/config.rs#L36-L49](src/config.rs#L36-L49)), and redacted `Debug` impl hiding `auth_token` ([src/config.rs#L52-L65](src/config.rs#L52-L65)).
- `Config::load` / `load_with_env`: distinguishes explicit `--config` (missing file is an error) from default `config.toml` (missing file falls back to defaults + env overrides) ([src/config.rs#L112-L148](src/config.rs#L112-L148)).
- `apply_env_overrides`: parses all 8 `EVELOG_*` variables with typed integer/boolean helpers ([src/config.rs#L150-L176](src/config.rs#L150-L176), [src/config.rs#L236-L256](src/config.rs#L236-L256)).
- `validate`: rejects blank `auth_token`, `bind_addr`, `log_dir`, or zero-valued capacities/intervals ([src/config.rs#L178-L208](src/config.rs#L178-L208)).
- `ensure_log_dir_writable`: creates `log_dir` and creates/removes `.evelog-write-probe-<pid>` ([src/config.rs#L211-L233](src/config.rs#L211-L233)).
- Unit tests covering missing/empty tokens, defaults, env overrides, explicit missing file, secret redaction, and directory creation ([src/config.rs#L258-L375](src/config.rs#L258-L375)).

#### [src/models.rs](src/models.rs)
- Constants: `MAX_IDENTIFIER_LEN = 64` and `TELEMETRY_EVENT_TYPE = "telemetry.env"` ([src/models.rs#L6-L7](src/models.rs#L6-L7)).
- `Severity` enum (`debug`, `info` default, `warn`, `error`, `critical`) ([src/models.rs#L11-L18](src/models.rs#L11-L18)).
- `IncomingEvent` struct with serde rename `"type" -> event_type`, default severity `info`, and default `data = {}` ([src/models.rs#L21-L33](src/models.rs#L21-L33)).
- `IncomingEvent::validate`: rejects empty/whitespace or >64 char `device` and `type` values ([src/models.rs#L46-L70](src/models.rs#L46-L70)).
- `StoredEvent` and RFC 3339 millisecond timestamp constructors (`from_incoming_now`, `from_incoming`) ([src/models.rs#L73-L104](src/models.rs#L73-L104)).
- Response envelopes: `AcceptedResponse`, `ErrorResponse`, and `HealthResponse` ([src/models.rs#L107-L142](src/models.rs#L107-L142)).
- Unit tests verifying defaults, full deserialization, missing/invalid fields, length bounds, and RFC 3339 formatting ([src/models.rs#L144-L251](src/models.rs#L144-L251)).

#### [src/auth.rs](src/auth.rs)
- `extract_bearer_token`: requires exact `"Bearer "` prefix and non-empty token ([src/auth.rs#L10-L19](src/auth.rs#L10-L19)).
- `verify_token`: rejects empty expected tokens and compares bytes with `subtle::ConstantTimeEq` ([src/auth.rs#L22-L27](src/auth.rs#L22-L27)).
- `require_bearer_auth`: Axum middleware returning JSON `401 Unauthorized` without logging token values ([src/auth.rs#L32-L54](src/auth.rs#L32-L54)).
- Unit tests for exact match, wrong token, missing/wrong prefix, and empty expected token ([src/auth.rs#L56-L87](src/auth.rs#L56-L87)).

#### [src/api.rs](src/api.rs)
- `AppState`: holds cloned `mpsc::Sender<StoredEvent>`, `Arc<str>` auth token, start `Instant`, and `queue_capacity` ([src/api.rs#L17-L33](src/api.rs#L17-L33)).
- `build_router`: exposes unauthenticated `GET /health` and layers `DefaultBodyLimit::max(max_body_bytes)` inside `require_bearer_auth` on `POST /events` so auth always runs first ([src/api.rs#L35-L48](src/api.rs#L35-L48)).
- `health_check`: returns `status`, `CARGO_PKG_VERSION`, `uptime_secs`, and `queue_capacity` ([src/api.rs#L50-L57](src/api.rs#L50-L57)).
- `ingest_event`: extracts raw `Bytes` (mapping `BytesRejection` to `413` or `400`), parses JSON (`400`), validates `IncomingEvent` (`400`), stamps `StoredEvent`, and enqueues via `try_send` (`202` or `503`) ([src/api.rs#L59-L115](src/api.rs#L59-L115)).

#### [src/writer.rs](src/writer.rs)
- `CSV_HEADER` constant (`timestamp,device,temp_c,humidity_pct\n`) and `OpenDailyFile` handle cache ([src/writer.rs#L10-L15](src/writer.rs#L10-L15)).
- `WriterActor::run`: loops over `rx.recv().await`, recovers from transient write errors by clearing handles, and flushes open files on shutdown ([src/writer.rs#L39-L76](src/writer.rs#L39-L76)).
- `WriterActor::write_event`: appends serialized JSONL line + `\n` + `flush().await`, then optionally appends CSV row for `telemetry.env` + `flush().await` ([src/writer.rs#L78-L106](src/writer.rs#L78-L106)).
- Path helpers (`events_jsonl_path`, `telemetry_csv_path`) and local-date extraction from `received_at_local` ([src/writer.rs#L109-L125](src/writer.rs#L109-L125)).
- `ensure_open_jsonl` / `ensure_open_csv`: reopen on date rollover; write `CSV_HEADER` iff file length is `0` ([src/writer.rs#L127-L180](src/writer.rs#L127-L180)).
- `format_csv_row`, `extract_csv_value`, and RFC 4180 `escape_csv_field` ([src/writer.rs#L183-L211](src/writer.rs#L183-L211)).
- Unit tests for numeric/missing fields and CSV escaping ([src/writer.rs#L213-L259](src/writer.rs#L213-L259)).

#### [src/retention.rs](src/retention.rs)
- `PruneReport` struct tracking deleted paths, kept count, and ignored count ([src/retention.rs#L9-L14](src/retention.rs#L9-L14)).
- `parse_log_file_date` & `is_strict_iso_date`: accept only `events_YYYY-MM-DD.jsonl` and `telemetry_YYYY-MM-DD.csv` with exact 10-byte ASCII `YYYY-MM-DD` dates ([src/retention.rs#L20-L42](src/retention.rs#L20-L42)).
- `prune_expired_logs`: computes overflow-safe cutoff date and removes only regular files strictly older than `today - retention_days` ([src/retention.rs#L47-L92](src/retention.rs#L47-L92)).
- `run_retention_loop` & `run_once`: execute immediately on startup, skip duplicate first interval tick, loop on `tokio::select!` with `shutdown.changed()` ([src/retention.rs#L97-L153](src/retention.rs#L97-L153)).
- Unit tests for strict matching and rejection of invalid/unrelated filenames ([src/retention.rs#L155-L181](src/retention.rs#L155-L181)).

#### [src/main.rs](src/main.rs)
- Zero-dependency CLI parser (`--config <path>`, `--config=<path>`, `-h`/`--help`) and usage printer ([src/main.rs#L13-L61](src/main.rs#L13-L61)).
- `main`: initializes `tracing_subscriber` with `EnvFilter`, loads/validates config, verifies `log_dir` writability, binds `TcpListener`, spawns `WriterActor` and `run_retention_loop`, serves router with graceful shutdown, drains writer, stops pruner, and returns `ExitCode` ([src/main.rs#L63-L151](src/main.rs#L63-L151)).
- `shutdown_signal`: handles `SIGINT` and Unix `SIGTERM` ([src/main.rs#L153-L180](src/main.rs#L153-L180)).

### Integration Tests (`tests/`)

| File | Coverage & Citations |
| :--- | :--- |
| [tests/api_tests.rs](tests/api_tests.rs) | 9 end-to-end HTTP tests via `tower::ServiceExt::oneshot`: `health_returns_ok_without_auth` ([L44](tests/api_tests.rs#L44)), missing auth `401` ([L64](tests/api_tests.rs#L64)), wrong token `401` ([L80](tests/api_tests.rs#L80)), valid JSONL persistence ([L97](tests/api_tests.rs#L97)), telemetry CSV single-header mirroring ([L143](tests/api_tests.rs#L143)), invalid JSON `400` ([L189](tests/api_tests.rs#L189)), validation error `400` ([L206](tests/api_tests.rs#L206)), oversized body `413` ([L223](tests/api_tests.rs#L223)), and queue-full `503` ([L245](tests/api_tests.rs#L245)). |
| [tests/rotation_tests.rs](tests/rotation_tests.rs) | 4 storage tests: deterministic retention boundary (`35` vs `36` days) + unrelated file preservation ([L11](tests/rotation_tests.rs#L11)), current-local-date prune ([L56](tests/rotation_tests.rs#L56)), daily JSONL/CSV rotation across midnight ([L76](tests/rotation_tests.rs#L76)), and disabled CSV mirroring ([L117](tests/rotation_tests.rs#L117)). |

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
- **New mirrored file format:** Add a constant in [src/models.rs](src/models.rs#L7), add an `OpenDailyFile` slot in [src/writer.rs](src/writer.rs#L20-L26), write from `WriterActor::write_event` ([src/writer.rs#L78-L106](src/writer.rs#L78-L106)), and register the filename pattern in `parse_log_file_date` ([src/retention.rs#L20-L33](src/retention.rs#L20-L33)).
- **Additional output sinks:** For durable local sinks (e.g., SQLite), integrate directly inside `WriterActor`. For network sinks (e.g., MQTT/webhooks), fan out via a second bounded `mpsc` channel and independent task so network latency never stalls disk writes.
