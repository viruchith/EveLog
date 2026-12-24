use crate::auth::{require_bearer_auth, AuthenticatedClient, ClientToken};
use crate::config::DEFAULT_TOKEN_LABEL;
use crate::models::{AcceptedResponse, ErrorResponse, HealthResponse, IncomingEvent, StoredEvent};
use crate::mqtt::MqttPublisher;
use crate::sse::{sse_stream, SseHub};
use crate::webhooks::WebhookDispatcher;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Extension, State};
use axum::http::StatusCode;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

#[derive(Clone)]
pub struct AppState {
    pub tx: mpsc::Sender<StoredEvent>,
    pub auth_tokens: Arc<[ClientToken]>,
    pub started_at: Instant,
    pub queue_capacity: usize,
    pub sse: Option<SseHub>,
    pub webhooks: Option<WebhookDispatcher>,
    pub mqtt: Option<MqttPublisher>,
}

impl AppState {
    pub fn new(tx: mpsc::Sender<StoredEvent>, auth_token: String, queue_capacity: usize) -> Self {
        Self::with_tokens(
            tx,
            vec![ClientToken::new(DEFAULT_TOKEN_LABEL, auth_token)],
            queue_capacity,
        )
    }

    pub fn with_tokens(
        tx: mpsc::Sender<StoredEvent>,
        auth_tokens: Vec<ClientToken>,
        queue_capacity: usize,
    ) -> Self {
        Self {
            tx,
            auth_tokens: Arc::from(auth_tokens),
            started_at: Instant::now(),
            queue_capacity,
            sse: None,
            webhooks: None,
            mqtt: None,
        }
    }

    pub fn with_sse(mut self, sse: SseHub) -> Self {
        self.sse = Some(sse);
        self
    }

    pub fn with_webhooks(mut self, webhooks: WebhookDispatcher) -> Self {
        self.webhooks = Some(webhooks);
        self
    }

    pub fn with_mqtt(mut self, mqtt: MqttPublisher) -> Self {
        self.mqtt = Some(mqtt);
        self
    }
}

pub fn build_router(state: AppState, max_body_bytes: usize) -> Router {
    let mut protected = Router::new()
        .route("/events", post(ingest_event))
        .route_layer(DefaultBodyLimit::max(max_body_bytes));

    if state.sse.is_some() {
        protected = protected.route("/events/stream", get(sse_stream));
    }

    let protected = protected.route_layer(middleware::from_fn_with_state(
        state.clone(),
        require_bearer_auth,
    ));

    Router::new()
        .route("/health", get(health_check))
        .merge(protected)
        .with_state(state)
}

async fn health_check(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        uptime_secs: state.started_at.elapsed().as_secs(),
        queue_capacity: state.queue_capacity,
    })
}

async fn ingest_event(
    State(state): State<AppState>,
    client: Option<Extension<AuthenticatedClient>>,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let bytes = match body {
        Ok(b) => b,
        Err(rejection) => {
            let status = rejection.status();
            let message = if status == StatusCode::PAYLOAD_TOO_LARGE {
                "payload too large".to_string()
            } else {
                rejection.body_text()
            };
            return (status, Json(ErrorResponse::new(message))).into_response();
        }
    };

    let incoming: IncomingEvent = match serde_json::from_slice(&bytes) {
        Ok(event) => event,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse::new(format!("invalid JSON payload: {err}"))),
            )
                .into_response();
        }
    };

    if let Err(err) = incoming.validate() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse::new(err.to_string())),
        )
            .into_response();
    }

    let client_label = client
        .as_ref()
        .map(|Extension(AuthenticatedClient(label))| label.as_str())
        .unwrap_or("unknown");

    let stored = StoredEvent::from_incoming_now(incoming);
    let needs_fanout = state.sse.as_ref().is_some_and(SseHub::has_subscribers)
        || state.webhooks.is_some()
        || state.mqtt.is_some();
    let fanout_event = needs_fanout.then(|| Arc::new(stored.clone()));

    match state.tx.try_send(stored) {
        Ok(()) => {
            if let Some(event) = fanout_event {
                if let Some(hub) = state.sse.as_ref().filter(|h| h.has_subscribers()) {
                    hub.publish(Arc::clone(&event));
                }
                if let Some(dispatcher) = state.webhooks.as_ref() {
                    dispatcher.enqueue(Arc::clone(&event));
                }
                if let Some(publisher) = state.mqtt.as_ref() {
                    publisher.enqueue(event);
                }
            }
            tracing::debug!(client = client_label, "accepted event");
            (StatusCode::ACCEPTED, Json(AcceptedResponse::accepted())).into_response()
        }
        Err(TrySendError::Full(_)) => {
            tracing::warn!("writer queue full; returning 503 Service Unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ErrorResponse::new("writer queue is full")),
            )
                .into_response()
        }
        Err(TrySendError::Closed(_)) => {
            tracing::error!("writer queue closed; returning 503 Service Unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ErrorResponse::new("writer unavailable")),
            )
                .into_response()
        }
    }
}
