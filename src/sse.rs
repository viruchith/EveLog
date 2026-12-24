use crate::api::AppState;
use crate::filter::{parse_csv_list, parse_severity, EventFilter};
use crate::models::{ErrorResponse, StoredEvent};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::stream;
use serde::Deserialize;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};

/// Shared broadcast hub backing `GET /events/stream`.
#[derive(Clone)]
pub struct SseHub {
    tx: broadcast::Sender<Arc<StoredEvent>>,
    active_subscribers: Arc<AtomicUsize>,
    max_subscribers: usize,
    keepalive_secs: u64,
    shutdown: watch::Receiver<bool>,
}

impl SseHub {
    pub fn new(
        buffer_capacity: usize,
        max_subscribers: usize,
        keepalive_secs: u64,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let (tx, _rx) = broadcast::channel(buffer_capacity);
        Self {
            tx,
            active_subscribers: Arc::new(AtomicUsize::new(0)),
            max_subscribers,
            keepalive_secs,
            shutdown,
        }
    }

    pub fn has_subscribers(&self) -> bool {
        self.tx.receiver_count() > 0
    }

    pub fn active_subscribers(&self) -> usize {
        self.active_subscribers.load(Ordering::Acquire)
    }

    /// Non-blocking broadcast to all connected SSE subscribers.
    /// Returns silently if no subscriber is connected.
    pub fn publish(&self, event: Arc<StoredEvent>) {
        let _ = self.tx.send(event);
    }

    fn try_acquire_subscriber(&self) -> Option<SubscriberGuard> {
        let mut current = self.active_subscribers.load(Ordering::Acquire);
        loop {
            if current >= self.max_subscribers {
                return None;
            }
            match self.active_subscribers.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(SubscriberGuard {
                        counter: Arc::clone(&self.active_subscribers),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }
}

struct SubscriberGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct SseQuery {
    pub device: Option<String>,
    #[serde(rename = "type")]
    pub event_type: Option<String>,
    pub type_prefix: Option<String>,
    pub min_severity: Option<String>,
}

impl SseQuery {
    pub fn into_filter(self) -> Result<EventFilter, String> {
        let min_severity = match self.min_severity {
            Some(raw) if !raw.trim().is_empty() => parse_severity(&raw)?,
            _ => crate::models::Severity::Debug,
        };
        Ok(EventFilter {
            devices: self
                .device
                .as_deref()
                .map(parse_csv_list)
                .unwrap_or_default(),
            types: self
                .event_type
                .as_deref()
                .map(parse_csv_list)
                .unwrap_or_default(),
            type_prefixes: self
                .type_prefix
                .as_deref()
                .map(parse_csv_list)
                .unwrap_or_default(),
            min_severity,
        })
    }
}

struct StreamState {
    rx: broadcast::Receiver<Arc<StoredEvent>>,
    filter: EventFilter,
    shutdown: watch::Receiver<bool>,
    _guard: SubscriberGuard,
}

/// Authenticated `GET /events/stream` Server-Sent Events handler.
pub async fn sse_stream(State(state): State<AppState>, Query(query): Query<SseQuery>) -> Response {
    let Some(hub) = state.sse.as_ref() else {
        return (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse::new("SSE streaming is disabled")),
        )
            .into_response();
    };

    if *hub.shutdown.borrow() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse::new("server is shutting down")),
        )
            .into_response();
    }

    let filter = match query.into_filter() {
        Ok(f) => f,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(ErrorResponse::new(msg))).into_response()
        }
    };

    let Some(guard) = hub.try_acquire_subscriber() else {
        tracing::warn!(
            max_subscribers = hub.max_subscribers,
            "SSE subscriber limit reached; returning 503 Service Unavailable"
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse::new("SSE subscriber limit reached")),
        )
            .into_response();
    };

    let initial = StreamState {
        rx: hub.tx.subscribe(),
        filter,
        shutdown: hub.shutdown.clone(),
        _guard: guard,
    };

    let event_stream = stream::unfold(initial, |mut s| async move {
        if *s.shutdown.borrow() {
            return None;
        }
        loop {
            tokio::select! {
                biased;
                changed = s.shutdown.changed() => {
                    if changed.is_err() || *s.shutdown.borrow() {
                        return None;
                    }
                }
                msg = s.rx.recv() => {
                    match msg {
                        Ok(event) => {
                            if !s.filter.matches(&event) {
                                continue;
                            }
                            match serde_json::to_string(&*event) {
                                Ok(json) => {
                                    let sse_event = Event::default()
                                        .event(&event.event_type)
                                        .data(json);
                                    return Some((Ok::<Event, Infallible>(sse_event), s));
                                }
                                Err(err) => {
                                    tracing::error!(error = %err, "failed to serialize SSE event");
                                    continue;
                                }
                            }
                        }
                        Err(RecvError::Lagged(skipped)) => {
                            let payload = serde_json::json!({ "skipped": skipped }).to_string();
                            let sse_event = Event::default().event("lagged").data(payload);
                            return Some((Ok::<Event, Infallible>(sse_event), s));
                        }
                        Err(RecvError::Closed) => return None,
                    }
                }
            }
        }
    });

    Sse::new(event_stream)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(hub.keepalive_secs))
                .text("keep-alive"),
        )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Severity;

    #[test]
    fn query_parses_all_filter_fields() {
        let q = SseQuery {
            device: Some("esp32-a, esp32-b".to_string()),
            event_type: Some("alarm.breach".to_string()),
            type_prefix: Some("door.".to_string()),
            min_severity: Some("warn".to_string()),
        };
        let f = q.into_filter().unwrap();
        assert_eq!(f.devices, vec!["esp32-a", "esp32-b"]);
        assert_eq!(f.types, vec!["alarm.breach"]);
        assert_eq!(f.type_prefixes, vec!["door."]);
        assert_eq!(f.min_severity, Severity::Warn);
    }

    #[test]
    fn query_rejects_invalid_severity() {
        let q = SseQuery {
            min_severity: Some("panic".to_string()),
            ..SseQuery::default()
        };
        assert!(q.into_filter().is_err());
    }

    #[test]
    fn subscriber_guard_enforces_cap_and_releases_on_drop() {
        let (_tx, rx) = watch::channel(false);
        let hub = SseHub::new(8, 2, 15, rx);

        let g1 = hub.try_acquire_subscriber().expect("slot 1");
        let g2 = hub.try_acquire_subscriber().expect("slot 2");
        assert!(hub.try_acquire_subscriber().is_none(), "cap enforced");
        assert_eq!(hub.active_subscribers(), 2);

        drop(g1);
        assert_eq!(hub.active_subscribers(), 1);
        let _g3 = hub.try_acquire_subscriber().expect("slot freed");
        drop(g2);
    }
}
