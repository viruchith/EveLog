use axum::body::{Body, Bytes};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::routing::post;
use axum::Router;
use evelog::api::{build_router, AppState};
use evelog::filter::EventFilter;
use evelog::models::Severity;
use evelog::mqtt::MqttPublisher;
use evelog::sse::SseHub;
use evelog::webhooks::{
    sign_payload, WebhookDispatcher, WebhookTarget, WebhookWorker, SIGNATURE_HEADER,
};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Mutex};
use tower::ServiceExt;

const TEST_TOKEN: &str = "fanout-test-token";

#[derive(Clone)]
struct CapturedWebhook {
    auth: Option<String>,
    signature: Option<String>,
    body: Vec<u8>,
}

#[tokio::test]
async fn webhook_delivers_filtered_event_with_hmac_and_retries() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let captured = Arc::new(Mutex::new(Vec::<CapturedWebhook>::new()));

    let attempts_srv = Arc::clone(&attempts);
    let captured_srv = Arc::clone(&captured);
    let mock_app = Router::new().route(
        "/hook",
        post(move |headers: HeaderMap, body: Bytes| {
            let attempts = Arc::clone(&attempts_srv);
            let captured = Arc::clone(&captured_srv);
            async move {
                let n = attempts.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Force a transient failure to verify retry behavior.
                    return StatusCode::INTERNAL_SERVER_ERROR;
                }
                captured.lock().await.push(CapturedWebhook {
                    auth: headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned),
                    signature: headers
                        .get(SIGNATURE_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned),
                    body: body.to_vec(),
                });
                StatusCode::OK
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, mock_app).await.unwrap();
    });

    let hmac_secret = "my-webhook-hmac-secret";
    let target = WebhookTarget {
        name: "door-alerts".to_string(),
        url: format!("http://{addr}/hook"),
        filter: EventFilter {
            type_prefixes: vec!["door.".to_string()],
            min_severity: Severity::Warn,
            ..EventFilter::default()
        },
        timeout: Duration::from_secs(2),
        max_retries: 2,
        bearer_token: Some("hook-bearer-123".to_string()),
        hmac_secret: Some(hmac_secret.to_string()),
    };

    let (wh_tx, wh_rx) = mpsc::channel(16);
    let wh_worker = WebhookWorker::new(vec![target], wh_rx).unwrap();
    let wh_handle = tokio::spawn(wh_worker.run());

    let (writer_tx, mut writer_rx) = mpsc::channel(16);
    let writer_drain = tokio::spawn(async move { while writer_rx.recv().await.is_some() {} });

    let state = AppState::new(writer_tx, TEST_TOKEN.to_string(), 16)
        .with_webhooks(WebhookDispatcher::new(wh_tx));
    let app = build_router(state, 65_536);

    // Non-matching event (info severity) must not trigger webhook.
    let skip_req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"device": "esp32-door-01", "type": "door.closed", "severity": "info"})
                .to_string(),
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(skip_req).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Matching event triggers webhook (fails once with 500, succeeds on retry).
    let hit_req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"device": "esp32-door-01", "type": "door.open", "severity": "warn", "data": {"armed": true}})
                .to_string(),
        ))
        .unwrap();
    assert_eq!(
        app.oneshot(hit_req).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // Dropping app closes webhook sender so worker drains cleanly.
    tokio::time::timeout(Duration::from_secs(5), wh_handle)
        .await
        .expect("webhook worker timed out")
        .unwrap();
    writer_drain.await.unwrap();
    server.abort();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let items = captured.lock().await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].auth.as_deref(), Some("Bearer hook-bearer-123"));
    assert_eq!(
        items[0].signature.as_deref(),
        Some(sign_payload(hmac_secret, &items[0].body).as_str())
    );
    let parsed: Value = serde_json::from_slice(&items[0].body).unwrap();
    assert_eq!(parsed["type"], "door.open");
    assert_eq!(parsed["data"]["armed"], true);
}

#[tokio::test]
async fn all_three_fanout_options_operate_simultaneously() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (writer_tx, mut writer_rx) = mpsc::channel(16);
    let (wh_tx, mut wh_rx) = mpsc::channel(16);
    let (mq_tx, mut mq_rx) = mpsc::channel(16);

    let hub = SseHub::new(16, 4, 60, shutdown_rx);
    let state = AppState::new(writer_tx, TEST_TOKEN.to_string(), 16)
        .with_sse(hub)
        .with_webhooks(WebhookDispatcher::new(wh_tx))
        .with_mqtt(MqttPublisher::new(mq_tx));
    let app = build_router(state, 65_536);

    let stream_req = Request::builder()
        .uri("/events/stream?type=door.open")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let mut sse_body = app.clone().oneshot(stream_req).await.unwrap().into_body();

    let post_req = Request::builder()
        .method("POST")
        .uri("/events")
        .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"device":"esp32-door-01","type":"door.open","severity":"warn"}"#,
        ))
        .unwrap();
    assert_eq!(
        app.oneshot(post_req).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // 1. Writer received event
    let persisted = writer_rx.recv().await.unwrap();
    assert_eq!(persisted.event_type, "door.open");

    // 2. Webhook queue received event
    let wh_evt = wh_rx.recv().await.unwrap();
    assert_eq!(wh_evt.event_type, "door.open");

    // 3. MQTT queue received event
    let mq_evt = mq_rx.recv().await.unwrap();
    assert_eq!(mq_evt.event_type, "door.open");

    // 4. SSE subscriber received event
    let frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let text = String::from_utf8(frame.to_vec()).unwrap();
    assert!(text.contains("event: door.open"), "got: {text}");

    shutdown_tx.send(true).unwrap();
}
