use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use evelog::api::{build_router, AppState};
use evelog::sse::SseHub;
use http_body_util::BodyExt;
use serde_json::json;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tower::ServiceExt;

const TEST_TOKEN: &str = "sse-test-token";

async fn read_next_chunk(body: &mut Body) -> Option<String> {
    let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("timed out waiting for SSE frame")?;
    let bytes = frame.expect("frame error").into_data().ok()?;
    Some(String::from_utf8(bytes.to_vec()).expect("valid utf8"))
}

#[tokio::test]
async fn sse_route_returns_404_when_disabled() {
    let (tx, _rx) = mpsc::channel(16);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 16);
    let app = build_router(state, 65_536);

    let req = Request::builder()
        .uri("/events/stream")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn sse_route_requires_bearer_auth() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tx, _rx) = mpsc::channel(16);
    let hub = SseHub::new(16, 4, 15, shutdown_rx);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 16).with_sse(hub);
    let app = build_router(state, 65_536);

    let req = Request::builder()
        .uri("/events/stream")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn sse_rejects_invalid_min_severity_query() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tx, _rx) = mpsc::channel(16);
    let hub = SseHub::new(16, 4, 15, shutdown_rx);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 16).with_sse(hub);
    let app = build_router(state, 65_536);

    let req = Request::builder()
        .uri("/events/stream?min_severity=bogus")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn sse_streams_filtered_events_and_closes_on_shutdown() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tx, _rx) = mpsc::channel(16);
    let hub = SseHub::new(16, 4, 60, shutdown_rx);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 16).with_sse(hub.clone());
    let app = build_router(state, 65_536);

    let stream_req = Request::builder()
        .uri("/events/stream?type_prefix=door.&min_severity=warn")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(stream_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(content_type.starts_with("text/event-stream"));
    assert_eq!(hub.active_subscribers(), 1);

    let mut body = resp.into_body();

    // Non-matching events must be skipped.
    let payloads = vec![
        json!({"device": "esp32-door-01", "type": "door.closed", "severity": "info"}),
        json!({"device": "esp32-dht-01", "type": "telemetry.env", "severity": "warn"}),
        json!({"device": "esp32-door-01", "type": "door.open", "severity": "warn", "data": {"armed": true}}),
    ];
    for p in payloads {
        let req = Request::builder()
            .method("POST")
            .uri("/events")
            .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(p.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::ACCEPTED
        );
    }

    let chunk = read_next_chunk(&mut body)
        .await
        .expect("expected SSE event");
    assert!(chunk.contains("event: door.open"), "got: {chunk}");
    assert!(chunk.contains("\"armed\":true"), "got: {chunk}");

    // Shutdown closes the active stream promptly and releases the subscriber slot.
    shutdown_tx.send(true).unwrap();
    assert!(read_next_chunk(&mut body).await.is_none());
    drop(body);
    assert_eq!(hub.active_subscribers(), 0);
}

#[tokio::test]
async fn sse_does_not_broadcast_when_writer_queue_is_full() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tx, _rx) = mpsc::channel(1);
    let hub = SseHub::new(16, 4, 60, shutdown_rx);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 1).with_sse(hub);
    let app = build_router(state, 65_536);

    let stream_req = Request::builder()
        .uri("/events/stream")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let mut body = app.clone().oneshot(stream_req).await.unwrap().into_body();

    // First fills writer queue -> 202 and delivered to SSE.
    let req1 = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"device":"d1","type":"door.first"}"#))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req1).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Second fails backpressure -> 503 and must NOT appear on SSE.
    let req2 = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"device":"d1","type":"door.dropped"}"#))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req2).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    let chunk = read_next_chunk(&mut body).await.unwrap();
    assert!(chunk.contains("event: door.first"), "got: {chunk}");

    let next = tokio::time::timeout(Duration::from_millis(100), body.frame()).await;
    assert!(next.is_err(), "dropped event must not be broadcast");
}

#[tokio::test]
async fn sse_enforces_max_subscribers_and_emits_lagged_notice() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(16);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });

    let hub = SseHub::new(2, 1, 60, shutdown_rx);
    let state = AppState::new(tx, TEST_TOKEN.to_string(), 16).with_sse(hub);
    let app = build_router(state, 65_536);

    let req1 = Request::builder()
        .uri("/events/stream")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let resp1 = app.clone().oneshot(req1).await.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let mut body1 = resp1.into_body();

    // Second subscriber exceeds max_subscribers=1 -> 503.
    let req2 = Request::builder()
        .uri("/events/stream")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req2).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    // Overflow buffer_capacity=2 without reading.
    for i in 0..4 {
        let req = Request::builder()
            .method("POST")
            .uri("/events")
            .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"device":"d1","type":"door.evt{i}"}}"#
            )))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::ACCEPTED
        );
    }

    let first = read_next_chunk(&mut body1).await.unwrap();
    assert!(first.contains("event: lagged"), "got: {first}");
    assert!(first.contains("\"skipped\":2"), "got: {first}");

    // Dropping stream frees slot for a new subscriber.
    drop(body1);
    let req3 = Request::builder()
        .uri("/events/stream")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.oneshot(req3).await.unwrap().status(), StatusCode::OK);
}
