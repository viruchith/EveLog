use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use chrono::Local;
use evelog::api::{build_router, AppState};
use evelog::auth::ClientToken;
use evelog::writer::{events_jsonl_path, telemetry_csv_path, WriterActor, CSV_HEADER};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tower::ServiceExt;

const TEST_TOKEN: &str = "test-bearer-token-123";

struct TestHarness {
    app: axum::Router,
    writer_handle: JoinHandle<()>,
    log_dir: std::path::PathBuf,
    _temp: tempfile::TempDir,
}

fn setup(queue_capacity: usize, max_body_bytes: usize, csv_mirror: bool) -> TestHarness {
    let temp = tempdir().unwrap();
    let log_dir = temp.path().to_path_buf();
    let (tx, rx) = mpsc::channel(queue_capacity);
    let writer_handle = tokio::spawn(WriterActor::new(log_dir.clone(), csv_mirror, rx).run());
    let state = AppState::new(tx, TEST_TOKEN.to_string(), queue_capacity);
    let app = build_router(state, max_body_bytes);
    TestHarness {
        app,
        writer_handle,
        log_dir,
        _temp: temp,
    }
}

async fn read_json(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn health_returns_ok_without_auth() {
    let h = setup(64, 65_536, true);

    let req = Request::builder()
        .uri("/health")
        .body(Body::empty())
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = read_json(resp).await;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["queue_capacity"], 64);
    assert!(body["uptime_secs"].is_u64());

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_without_auth_returns_401() {
    let h = setup(64, 65_536, true);

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"device":"esp32-01","type":"door.open"}"#))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_with_wrong_token_returns_401() {
    let h = setup(64, 65_536, true);

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer wrong-token")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"device":"esp32-01","type":"door.open"}"#))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_valid_persists_jsonl() {
    let h = setup(64, 65_536, true);
    let payload = json!({
        "device": "esp32-door-01",
        "type": "door.open",
        "severity": "warn",
        "data": { "armed": true, "rssi": -58 }
    });

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let body = read_json(resp).await;
    assert_eq!(body["ok"], true);
    assert_eq!(body["accepted"], true);

    // Wait for writer to drain after router (and sender) were dropped by oneshot.
    h.writer_handle.await.unwrap();

    let today = Local::now().format("%Y-%m-%d").to_string();
    let jsonl_path = events_jsonl_path(&h.log_dir, &today);
    let content = fs::read_to_string(&jsonl_path).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines.len(), 1);

    let stored: Value = serde_json::from_str(lines[0]).unwrap();
    assert!(stored["received_at_utc"].is_string());
    assert!(stored["received_at_local"].is_string());
    assert_eq!(stored["device"], "esp32-door-01");
    assert_eq!(stored["type"], "door.open");
    assert_eq!(stored["severity"], "warn");
    assert_eq!(stored["data"]["armed"], true);
    assert_eq!(stored["data"]["rssi"], -58);

    // Non-telemetry event must not create a CSV file.
    assert!(!telemetry_csv_path(&h.log_dir, &today).exists());
}

#[tokio::test]
async fn post_telemetry_events_write_jsonl_and_csv_without_duplicate_header() {
    let h = setup(64, 65_536, true);

    let p1 = json!({
        "device": "esp32-dht-01",
        "type": "telemetry.env",
        "data": { "temp_c": 24.5, "humidity_pct": 55.0 }
    });
    let p2 = json!({
        "device": "esp32-dht-01",
        "type": "telemetry.env",
        "data": { "temp_c": 25.1, "humidity_pct": 53.8 }
    });

    for payload in [p1, p2] {
        let req = Request::builder()
            .method("POST")
            .uri("/events")
            .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let resp = h.app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
    }

    drop(h.app);
    h.writer_handle.await.unwrap();

    let today = Local::now().format("%Y-%m-%d").to_string();
    let jsonl = fs::read_to_string(events_jsonl_path(&h.log_dir, &today)).unwrap();
    assert_eq!(jsonl.lines().count(), 2);

    let csv = fs::read_to_string(telemetry_csv_path(&h.log_dir, &today)).unwrap();
    let csv_lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        csv_lines.len(),
        3,
        "expected 1 header + 2 rows, got:\n{csv}"
    );
    assert_eq!(format!("{}\n", csv_lines[0]), CSV_HEADER);
    assert!(csv_lines[1].ends_with(",esp32-dht-01,24.5,55.0"));
    assert!(csv_lines[2].ends_with(",esp32-dht-01,25.1,53.8"));
}

#[tokio::test]
async fn post_events_invalid_json_returns_400() {
    let h = setup(64, 65_536, true);

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{not valid json"))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_validation_error_returns_400() {
    let h = setup(64, 65_536, true);

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"device":"","type":"door.open"}"#))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_oversized_body_returns_413() {
    let h = setup(64, 64, true);
    let huge = json!({
        "device": "esp32-01",
        "type": "door.open",
        "data": { "pad": "x".repeat(256) }
    });

    let req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(huge.to_string()))
        .unwrap();
    let resp = h.app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    h.writer_handle.await.unwrap();
}

#[tokio::test]
async fn post_events_returns_503_when_queue_full() {
    let temp = tempdir().unwrap();
    let (tx, _rx) = mpsc::channel(1);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 1);
    let app = build_router(state, 65_536);

    let payload = r#"{"device":"esp32-01","type":"door.open"}"#;

    // First fills the queue (no writer draining _rx).
    let req1 = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req1).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Second overflows the queue -> 503.
    let req2 = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload))
        .unwrap();
    assert_eq!(
        app.oneshot(req2).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    drop(temp);
}

#[tokio::test]
async fn post_events_with_multiple_tokens_allows_any_device_name() {
    let temp = tempdir().unwrap();
    let log_dir = temp.path().to_path_buf();
    let (tx, rx) = mpsc::channel(16);
    let writer_handle = tokio::spawn(WriterActor::new(log_dir.clone(), false, rx).run());

    let tokens = vec![
        ClientToken::new("esp32-door-01", "token-door"),
        ClientToken::new("esp32-dht-01", "token-dht"),
    ];
    let state = AppState::with_tokens(tx, tokens, 16);
    let app = build_router(state, 65_536);

    // Client A's token can log under any device name (no binding).
    let req_a = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer token-door")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"shared-sensor-x","type":"door.open"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req_a).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Client B's token can also log under any device name (including the same one).
    let req_b = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer token-dht")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"shared-sensor-x","type":"telemetry.env"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req_b).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Unknown token is rejected.
    let req_unknown = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer unknown-token")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"shared-sensor-x","type":"door.open"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.oneshot(req_unknown).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    writer_handle.await.unwrap();

    let today = Local::now().format("%Y-%m-%d").to_string();
    let content = fs::read_to_string(events_jsonl_path(&log_dir, &today)).unwrap();
    assert_eq!(content.lines().count(), 2);
}

#[tokio::test]
async fn post_events_revoking_one_token_keeps_other_clients_working() {
    let (tx, _rx) = mpsc::channel(16);
    // Simulate removing "esp32-door-01" while keeping "esp32-dht-01" active.
    let state = AppState::with_tokens(tx, vec![ClientToken::new("esp32-dht-01", "token-dht")], 16);
    let app = build_router(state, 65_536);

    let revoked_req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer token-door")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"esp32-door-01","type":"door.open"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(revoked_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    let active_req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, "Bearer token-dht")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"esp32-dht-01","type":"telemetry.env"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.oneshot(active_req).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
}
