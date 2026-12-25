use crate::filter::EventFilter;
use crate::models::StoredEvent;
use rumqttc::{AsyncClient, EventLoop, MqttOptions, QoS, Transport};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

/// Non-blocking enqueue handle shared across Axum handler tasks.
#[derive(Clone)]
pub struct MqttPublisher {
    tx: mpsc::Sender<Arc<StoredEvent>>,
}

impl MqttPublisher {
    pub fn new(tx: mpsc::Sender<Arc<StoredEvent>>) -> Self {
        Self { tx }
    }

    /// Enqueue an event for asynchronous MQTT publishing without blocking ingestion.
    pub fn enqueue(&self, event: Arc<StoredEvent>) {
        match self.tx.try_send(event) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                tracing::warn!("MQTT queue full; dropping event for MQTT publish");
            }
            Err(TrySendError::Closed(_)) => {
                tracing::error!("MQTT queue closed; dropping event for MQTT publish");
            }
        }
    }
}

/// Parameters required to start an [`MqttWorker`].
#[derive(Clone)]
pub struct MqttWorkerConfig {
    pub host: String,
    pub port: u16,
    pub client_id: String,
    pub topic_prefix: String,
    pub qos: u8,
    pub retain: bool,
    pub username: Option<String>,
    pub password: Option<String>,
    pub use_tls: bool,
    pub queue_capacity: usize,
    pub filter: EventFilter,
}

/// Sanitize a single MQTT topic segment to prevent wildcard or hierarchy injection.
pub fn sanitize_topic_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for ch in segment.trim().chars() {
        if ch == '/' || ch == '+' || ch == '#' || ch.is_whitespace() || ch.is_control() {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "unknown".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Build the MQTT topic `<prefix>/<sanitized_device>/<sanitized_type>`.
pub fn format_topic(prefix: &str, device: &str, event_type: &str) -> String {
    let clean_prefix = prefix.trim().trim_matches('/');
    let base = if clean_prefix.is_empty() {
        "evelog"
    } else {
        clean_prefix
    };
    format!(
        "{base}/{}/{}",
        sanitize_topic_segment(device),
        sanitize_topic_segment(event_type)
    )
}

fn build_mqtt_options(cfg: &MqttWorkerConfig) -> MqttOptions {
    let mut opts = MqttOptions::new(&cfg.client_id, &cfg.host, cfg.port);
    opts.set_keep_alive(Duration::from_secs(30));
    if let Some(user) = cfg.username.as_deref() {
        let pass = cfg.password.as_deref().unwrap_or("");
        opts.set_credentials(user, pass);
    }
    if cfg.use_tls {
        opts.set_transport(Transport::tls_with_default_config());
    }
    opts
}

fn to_qos(qos: u8) -> QoS {
    match qos {
        0 => QoS::AtMostOnce,
        _ => QoS::AtLeastOnce,
    }
}

/// Background MQTT publisher worker plus companion reconnect event loop task.
pub struct MqttWorker {
    client: AsyncClient,
    eventloop: EventLoop,
    topic_prefix: String,
    qos: QoS,
    retain: bool,
    filter: EventFilter,
    rx: mpsc::Receiver<Arc<StoredEvent>>,
}

impl MqttWorker {
    pub fn new(cfg: &MqttWorkerConfig, rx: mpsc::Receiver<Arc<StoredEvent>>) -> Self {
        let opts = build_mqtt_options(cfg);
        let (client, eventloop) = AsyncClient::new(opts, cfg.queue_capacity);
        Self {
            client,
            eventloop,
            topic_prefix: cfg.topic_prefix.clone(),
            qos: to_qos(cfg.qos),
            retain: cfg.retain,
            filter: cfg.filter.clone(),
            rx,
        }
    }

    pub async fn run(self) {
        tracing::info!(
            topic_prefix = %self.topic_prefix,
            qos = ?self.qos,
            retain = self.retain,
            "MQTT publisher worker started"
        );

        let mut eventloop = self.eventloop;
        let loop_task = tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "MQTT event loop error; retrying");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        });

        let mut rx = self.rx;
        while let Some(event) = rx.recv().await {
            if !self.filter.matches(&event) {
                continue;
            }
            let topic = format_topic(&self.topic_prefix, &event.device, &event.event_type);
            let payload = match serde_json::to_vec(&*event) {
                Ok(b) => b,
                Err(err) => {
                    tracing::error!(error = %err, "failed to serialize MQTT payload");
                    continue;
                }
            };
            if let Err(err) = self
                .client
                .try_publish(&topic, self.qos, self.retain, payload)
            {
                tracing::warn!(topic = %topic, error = %err, "failed to enqueue MQTT publish");
            }
        }

        let _ = tokio::time::timeout(Duration::from_secs(2), self.client.disconnect()).await;
        loop_task.abort();
        tracing::info!("MQTT publisher worker stopped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_topic_segment_blocks_wildcards_and_slashes() {
        assert_eq!(sanitize_topic_segment("esp32-door-01"), "esp32-door-01");
        assert_eq!(sanitize_topic_segment("a/b+c#d"), "a_b_c_d");
        assert_eq!(sanitize_topic_segment("  "), "unknown");
        assert_eq!(sanitize_topic_segment("///"), "unknown");
        assert_eq!(sanitize_topic_segment("room 1"), "room_1");
    }

    #[test]
    fn format_topic_builds_expected_hierarchy() {
        assert_eq!(
            format_topic("evelog", "esp32-door-01", "door.open"),
            "evelog/esp32-door-01/door.open"
        );
        assert_eq!(
            format_topic("/home/evelog/", "node/+", "alarm/#"),
            "home/evelog/node/alarm"
        );
    }
}
