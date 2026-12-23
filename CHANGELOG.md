# Changelog

All notable changes to **EveLog** (`evelog`) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Related Docs:** [README.md](README.md) · [TECHNICAL.md](TECHNICAL.md) · [CI Workflow](.github/workflows/ci.yml)

## [Unreleased]

## [0.2.0] - 2026-12-23

### Added
- Unbound per-client / per-device Bearer token support via `[auth_tokens]` in TOML and `EVELOG_AUTH_TOKENS` (`label=token,...`), enabling independent token rotation and revocation without binding tokens to the payload's `device` field.
- Full-slice constant-time token matching (`match_token`), redacted `ClientToken` debug formatting, and `AuthenticatedClient` request extension for debug-level client attribution.
- GitHub Actions CI workflow ([.github/workflows/ci.yml](.github/workflows/ci.yml)) validating formatting, Clippy, tests, release build, shell/Python script syntax, and **Semgrep** static analysis (`--error --metrics=off`).
- Mermaid `flowchart TD` architecture diagram in [README.md](README.md).

### Changed
- Pinned all GitHub Actions in [.github/workflows/ci.yml](.github/workflows/ci.yml) to verified full 40-character commit SHAs for supply-chain hardening.
- Documented inline `// nosemgrep:` rationales for verified false positives in `src/main.rs` and `src/retention.rs`.
- Changed license from MIT to **GNU General Public License v3.0** (`GPL-3.0-only`) and added verbatim [LICENSE](LICENSE) file with author/copyright metadata (Viruchith Ganesan, <https://viruchith.com>, <contact@viruchith.com>).
- Renamed project to **EveLog** (Cargo crate/binary `evelog`, `EVELOG_*` environment variables, `/home/dietpi/evelog/*` paths, and `deploy/evelog.service`).
- Enhanced [README.md](README.md) with GitHub badges, SEO metadata, feature summary, API table, and cross-links.
- Expanded [TECHNICAL.md](TECHNICAL.md) with Mermaid architecture/sequence diagrams, run/deploy/maintain runbook, and file-by-file implementation citations.
- Cross-linked [README.md](README.md), [TECHNICAL.md](TECHNICAL.md), and [CHANGELOG.md](CHANGELOG.md).

### Fixed
- Fixed the `Author & License` table-of-contents anchor in [README.md](README.md).

## [0.1.0] - 2026-12-22

### Added
- Neutral, device-agnostic HTTP event ingestion daemon built with Axum and Tokio.
- TOML configuration loader (`--config <path>`) with environment variable overrides, strict validation, and startup log directory writability probe.
- Constant-time Bearer token authentication middleware using `subtle::ConstantTimeEq` without secret logging.
- Endpoints:
  - `GET /health` (unauthenticated status, version, uptime, queue capacity).
  - `POST /events` (authenticated, size-limited, schema-validated ingestion returning `202`, `400`, `401`, `413`, or `503`).
- Server-side UTC and local RFC 3339 timestamping on ingestion.
- Single-writer actor backed by a bounded `tokio::sync::mpsc` channel with immediate flush after each event.
- Daily rotated JSONL persistence (`events_YYYY-MM-DD.jsonl`) and optional CSV mirroring (`telemetry_YYYY-MM-DD.csv`) for `telemetry.env` events.
- Filename-based background retention pruner (`retention_days`, default 35) executing on startup and periodically thereafter.
- Graceful shutdown on `SIGINT` and `SIGTERM` draining queued events before exit.
- Unit tests, HTTP integration tests (`tests/api_tests.rs`), and rotation/retention tests (`tests/rotation_tests.rs`).
- Optional Python smoke-test tooling (`tools/requirements.txt`, `tools/setup_venv.sh`, `tools/send_test_event.py`).
- Deployment artifacts (`deploy/cross-compile.sh`, `deploy/evelog.service`) and `config.example.toml`.
- Documentation ([README.md](README.md), [TECHNICAL.md](TECHNICAL.md), [CHANGELOG.md](CHANGELOG.md)).
