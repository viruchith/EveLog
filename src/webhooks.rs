use crate::filter::EventFilter;
use crate::models::StoredEvent;
use futures_util::future::join_all;
use hmac::{Hmac, Mac};
use reqwest::{header, Client, StatusCode};
use sha2::Sha256;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

type HmacSha256 = Hmac<Sha256>;

pub const SIGNATURE_HEADER: &str = "X-EveLog-Signature-256";
const INITIAL_BACKOFF_MS: u64 = 200;
const MAX_BACKOFF_SECS: u64 = 10;

/// Compiled outbound webhook target. Secrets are redacted in `Debug`.
#[derive(Clone)]
pub struct WebhookTarget {
    pub name: String,
    pub url: String,
    pub filter: EventFilter,
    pub timeout: Duration,
    pub max_retries: u32,
    pub bearer_token: Option<String>,
    pub hmac_secret: Option<String>,
}

impl fmt::Debug for WebhookTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookTarget")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("filter", &self.filter)
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "hmac_secret",
                &self.hmac_secret.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Non-blocking enqueue handle shared across Axum handler tasks.
#[derive(Clone)]
pub struct WebhookDispatcher {
    tx: mpsc::Sender<Arc<StoredEvent>>,
}

impl WebhookDispatcher {
    pub fn new(tx: mpsc::Sender<Arc<StoredEvent>>) -> Self {
        Self { tx }
    }

    /// Enqueue an event for asynchronous webhook delivery without ever blocking ingestion.
    pub fn enqueue(&self, event: Arc<StoredEvent>) {
        match self.tx.try_send(event) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                tracing::warn!("webhook queue full; dropping event for outbound webhooks");
            }
            Err(TrySendError::Closed(_)) => {
                tracing::error!("webhook queue closed; dropping event for outbound webhooks");
            }
        }
    }
}

/// Compute `sha256=<hex>` HMAC-SHA256 signature for a webhook payload body.
pub fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    format!("sha256={}", hex::encode(digest))
}

/// Background worker that delivers matching events to configured webhook targets.
pub struct WebhookWorker {
    client: Client,
    targets: Vec<WebhookTarget>,
    rx: mpsc::Receiver<Arc<StoredEvent>>,
}

impl WebhookWorker {
    pub fn new(
        targets: Vec<WebhookTarget>,
        rx: mpsc::Receiver<Arc<StoredEvent>>,
    ) -> Result<Self, reqwest::Error> {
        let client = Client::builder().build()?;
        Ok(Self {
            client,
            targets,
            rx,
        })
    }

    pub async fn run(mut self) {
        tracing::info!(
            targets = self.targets.len(),
            "webhook dispatcher worker started"
        );

        while let Some(event) = self.rx.recv().await {
            let matching: Vec<&WebhookTarget> = self
                .targets
                .iter()
                .filter(|t| t.filter.matches(&event))
                .collect();
            if matching.is_empty() {
                continue;
            }

            let body = match serde_json::to_vec(&*event) {
                Ok(b) => b,
                Err(err) => {
                    tracing::error!(error = %err, "failed to serialize webhook payload");
                    continue;
                }
            };

            let deliveries = matching
                .into_iter()
                .map(|target| deliver_to_target(&self.client, target, &body));
            join_all(deliveries).await;
        }

        tracing::info!("webhook dispatcher worker stopped");
    }
}

async fn deliver_to_target(client: &Client, target: &WebhookTarget, body: &[u8]) {
    let signature = target
        .hmac_secret
        .as_deref()
        .map(|secret| sign_payload(secret, body));

    for attempt in 0..=target.max_retries {
        let mut req = client
            .post(&target.url)
            .timeout(target.timeout)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.to_vec());

        if let Some(token) = target.bearer_token.as_deref() {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if let Some(sig) = signature.as_deref() {
            req = req.header(SIGNATURE_HEADER, sig);
        }

        let retryable = match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                tracing::debug!(target = %target.name, status = %resp.status(), "webhook delivered");
                return;
            }
            Ok(resp) => {
                let status = resp.status();
                let should_retry =
                    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                tracing::warn!(
                    target = %target.name,
                    status = %status,
                    attempt,
                    max_retries = target.max_retries,
                    retryable = should_retry,
                    "webhook returned non-success status"
                );
                should_retry
            }
            Err(err) => {
                tracing::warn!(
                    target = %target.name,
                    error = %err,
                    attempt,
                    max_retries = target.max_retries,
                    "webhook request failed"
                );
                true
            }
        };

        if !retryable || attempt == target.max_retries {
            break;
        }

        let backoff_ms = INITIAL_BACKOFF_MS.saturating_mul(1u64 << attempt.min(6));
        let delay = Duration::from_millis(backoff_ms).min(Duration::from_secs(MAX_BACKOFF_SECS));
        tokio::time::sleep(delay).await;
    }

    tracing::error!(target = %target.name, "webhook delivery exhausted retries");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_payload_produces_known_hmac_sha256_digest() {
        // Known vector: HMAC-SHA256(key="secret", msg="hello")
        let sig = sign_payload("secret", b"hello");
        assert_eq!(
            sig,
            "sha256=88aab3ede8d3adf94d26ab90d3bafd4a2083070c3bcce9c014ee04a443847c0b"
        );
    }

    #[test]
    fn webhook_target_debug_redacts_secrets() {
        let target = WebhookTarget {
            name: "door-hook".to_string(),
            url: "http://127.0.0.1:9999/hook".to_string(),
            filter: EventFilter::default(),
            timeout: Duration::from_secs(5),
            max_retries: 2,
            bearer_token: Some("super-secret-bearer".to_string()),
            hmac_secret: Some("super-secret-hmac".to_string()),
        };
        let rendered = format!("{target:?}");
        assert!(rendered.contains("door-hook"));
        assert!(!rendered.contains("super-secret-bearer"));
        assert!(!rendered.contains("super-secret-hmac"));
        assert!(rendered.contains("<redacted>"));
    }
}
