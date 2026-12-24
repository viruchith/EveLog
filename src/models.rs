use chrono::{DateTime, Local, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt;

pub const MAX_IDENTIFIER_LEN: usize = 64;
pub const TELEMETRY_EVENT_TYPE: &str = "telemetry.env";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    Critical,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct IncomingEvent {
    pub device: String,
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub severity: Severity,
    #[serde(default = "default_data")]
    pub data: Value,
}

fn default_data() -> Value {
    json!({})
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationError(pub String);

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ValidationError {}

impl IncomingEvent {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.device.trim().is_empty() {
            return Err(ValidationError(
                "field 'device' must be a non-empty string".to_string(),
            ));
        }
        if self.device.chars().count() > MAX_IDENTIFIER_LEN {
            return Err(ValidationError(format!(
                "field 'device' exceeds maximum length of {MAX_IDENTIFIER_LEN} characters"
            )));
        }
        if self.event_type.trim().is_empty() {
            return Err(ValidationError(
                "field 'type' must be a non-empty string".to_string(),
            ));
        }
        if self.event_type.chars().count() > MAX_IDENTIFIER_LEN {
            return Err(ValidationError(format!(
                "field 'type' exceeds maximum length of {MAX_IDENTIFIER_LEN} characters"
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredEvent {
    pub received_at_utc: String,
    pub received_at_local: String,
    pub device: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub severity: Severity,
    pub data: Value,
}

impl StoredEvent {
    pub fn from_incoming_now(incoming: IncomingEvent) -> Self {
        let now_utc = Utc::now();
        let now_local = now_utc.with_timezone(&Local);
        Self::from_incoming(incoming, now_utc, now_local)
    }

    pub fn from_incoming(
        incoming: IncomingEvent,
        now_utc: DateTime<Utc>,
        now_local: DateTime<Local>,
    ) -> Self {
        Self {
            received_at_utc: now_utc.to_rfc3339_opts(SecondsFormat::Millis, true),
            received_at_local: now_local.to_rfc3339_opts(SecondsFormat::Millis, false),
            device: incoming.device,
            event_type: incoming.event_type,
            severity: incoming.severity,
            data: incoming.data,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AcceptedResponse {
    pub ok: bool,
    pub accepted: bool,
}

impl AcceptedResponse {
    pub fn accepted() -> Self {
        Self {
            ok: true,
            accepted: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorResponse {
    pub ok: bool,
    pub error: String,
}

impl ErrorResponse {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            error: message.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
    pub uptime_secs: u64,
    pub queue_capacity: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_payload_deserializes_with_defaults() {
        let raw = r#"{"device":"esp32-door-01","type":"door.open"}"#;
        let event: IncomingEvent = serde_json::from_str(raw).unwrap();
        assert!(event.validate().is_ok());
        assert_eq!(event.severity, Severity::Info);
        assert_eq!(event.data, json!({}));
    }

    #[test]
    fn valid_payload_with_all_fields_deserializes() {
        let raw = r#"{
            "device": "esp32-door-01",
            "type": "door.open",
            "severity": "warn",
            "data": {"armed": true, "rssi": -58}
        }"#;
        let event: IncomingEvent = serde_json::from_str(raw).unwrap();
        assert!(event.validate().is_ok());
        assert_eq!(event.severity, Severity::Warn);
        assert_eq!(event.data["armed"], true);
        assert_eq!(event.data["rssi"], -58);
    }

    #[test]
    fn missing_device_fails_deserialization() {
        let raw = r#"{"type":"door.open"}"#;
        assert!(serde_json::from_str::<IncomingEvent>(raw).is_err());
    }

    #[test]
    fn missing_type_fails_deserialization() {
        let raw = r#"{"device":"esp32-01"}"#;
        assert!(serde_json::from_str::<IncomingEvent>(raw).is_err());
    }

    #[test]
    fn invalid_severity_fails_deserialization() {
        let raw = r#"{"device":"esp32-01","type":"door.open","severity":"fatal"}"#;
        assert!(serde_json::from_str::<IncomingEvent>(raw).is_err());
    }

    #[test]
    fn empty_device_or_type_fails_validation() {
        let e1 = IncomingEvent {
            device: "   ".to_string(),
            event_type: "door.open".to_string(),
            severity: Severity::Info,
            data: json!({}),
        };
        assert!(e1.validate().is_err());

        let e2 = IncomingEvent {
            device: "esp32-01".to_string(),
            event_type: String::new(),
            severity: Severity::Info,
            data: json!({}),
        };
        assert!(e2.validate().is_err());
    }

    #[test]
    fn oversized_strings_fail_validation() {
        let too_long = "a".repeat(MAX_IDENTIFIER_LEN + 1);
        let e1 = IncomingEvent {
            device: too_long.clone(),
            event_type: "door.open".to_string(),
            severity: Severity::Info,
            data: json!({}),
        };
        assert!(e1.validate().is_err());

        let e2 = IncomingEvent {
            device: "esp32-01".to_string(),
            event_type: too_long,
            severity: Severity::Info,
            data: json!({}),
        };
        assert!(e2.validate().is_err());

        let exact = "a".repeat(MAX_IDENTIFIER_LEN);
        let ok = IncomingEvent {
            device: exact.clone(),
            event_type: exact,
            severity: Severity::Debug,
            data: json!({}),
        };
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn stored_event_formats_rfc3339_timestamps() {
        let incoming = IncomingEvent {
            device: "esp32-01".to_string(),
            event_type: "telemetry.env".to_string(),
            severity: Severity::Info,
            data: json!({"temp_c": 24.5}),
        };
        let stored = StoredEvent::from_incoming_now(incoming);
        assert!(stored.received_at_utc.ends_with('Z'));
        assert!(DateTime::parse_from_rfc3339(&stored.received_at_utc).is_ok());
        assert!(DateTime::parse_from_rfc3339(&stored.received_at_local).is_ok());
    }
}
