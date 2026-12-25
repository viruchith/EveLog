use crate::models::{Severity, StoredEvent};

/// Shared event filter used by SSE, webhooks, and MQTT fan-out outputs.
///
/// Matching semantics:
/// - Empty list means "match all" for that field.
/// - Multiple entries inside a list are combined with OR.
/// - Different filter fields are combined with AND.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventFilter {
    pub devices: Vec<String>,
    pub types: Vec<String>,
    pub type_prefixes: Vec<String>,
    pub min_severity: Severity,
}

impl Default for EventFilter {
    fn default() -> Self {
        Self {
            devices: Vec::new(),
            types: Vec::new(),
            type_prefixes: Vec::new(),
            min_severity: Severity::Debug,
        }
    }
}

impl EventFilter {
    pub fn matches(&self, event: &StoredEvent) -> bool {
        if event.severity < self.min_severity {
            return false;
        }
        if !self.devices.is_empty() && !self.devices.iter().any(|d| d == &event.device) {
            return false;
        }
        let has_type_filter = !self.types.is_empty() || !self.type_prefixes.is_empty();
        if has_type_filter {
            let exact_match = self.types.iter().any(|t| t == &event.event_type);
            let prefix_match = self
                .type_prefixes
                .iter()
                .any(|p| event.event_type.starts_with(p.as_str()));
            if !exact_match && !prefix_match {
                return false;
            }
        }
        true
    }
}

/// Parse a severity name case-insensitively (`debug`, `info`, `warn`, `error`, `critical`).
pub fn parse_severity(raw: &str) -> Result<Severity, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "debug" => Ok(Severity::Debug),
        "info" => Ok(Severity::Info),
        "warn" => Ok(Severity::Warn),
        "error" => Ok(Severity::Error),
        "critical" => Ok(Severity::Critical),
        _ => Err(format!(
            "invalid severity '{raw}' (expected debug, info, warn, error, or critical)"
        )),
    }
}

/// Parse a comma-separated list query parameter into trimmed non-empty strings.
pub fn parse_csv_list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_event(device: &str, event_type: &str, severity: Severity) -> StoredEvent {
        StoredEvent {
            received_at_utc: "2026-12-24T16:45:00.000Z".to_string(),
            received_at_local: "2026-12-24T22:15:00.000+05:30".to_string(),
            device: device.to_string(),
            event_type: event_type.to_string(),
            severity,
            data: json!({}),
        }
    }

    #[test]
    fn default_filter_matches_everything() {
        let filter = EventFilter::default();
        assert!(filter.matches(&sample_event("d1", "door.open", Severity::Debug)));
        assert!(filter.matches(&sample_event("d2", "alarm.breach", Severity::Critical)));
    }

    #[test]
    fn min_severity_filters_lower_levels() {
        let filter = EventFilter {
            min_severity: Severity::Warn,
            ..EventFilter::default()
        };
        assert!(!filter.matches(&sample_event("d1", "door.open", Severity::Debug)));
        assert!(!filter.matches(&sample_event("d1", "door.open", Severity::Info)));
        assert!(filter.matches(&sample_event("d1", "door.open", Severity::Warn)));
        assert!(filter.matches(&sample_event("d1", "door.open", Severity::Error)));
        assert!(filter.matches(&sample_event("d1", "door.open", Severity::Critical)));
    }

    #[test]
    fn device_filter_matches_any_listed_device() {
        let filter = EventFilter {
            devices: vec!["esp32-door-01".to_string(), "esp32-door-02".to_string()],
            ..EventFilter::default()
        };
        assert!(filter.matches(&sample_event("esp32-door-01", "door.open", Severity::Info)));
        assert!(filter.matches(&sample_event("esp32-door-02", "door.open", Severity::Info)));
        assert!(!filter.matches(&sample_event("esp32-dht-01", "door.open", Severity::Info)));
    }

    #[test]
    fn exact_types_and_prefixes_combine_with_or() {
        let filter = EventFilter {
            types: vec!["alarm.breach".to_string()],
            type_prefixes: vec!["door.".to_string()],
            ..EventFilter::default()
        };
        assert!(filter.matches(&sample_event("d1", "door.open", Severity::Info)));
        assert!(filter.matches(&sample_event("d1", "door.closed", Severity::Info)));
        assert!(filter.matches(&sample_event("d1", "alarm.breach", Severity::Warn)));
        assert!(!filter.matches(&sample_event("d1", "alarm.armed", Severity::Info)));
        assert!(!filter.matches(&sample_event("d1", "telemetry.env", Severity::Info)));
    }

    #[test]
    fn distinct_filter_fields_combine_with_and() {
        let filter = EventFilter {
            devices: vec!["esp32-door-01".to_string()],
            type_prefixes: vec!["door.".to_string()],
            min_severity: Severity::Warn,
            ..EventFilter::default()
        };
        assert!(filter.matches(&sample_event("esp32-door-01", "door.open", Severity::Warn)));
        assert!(!filter.matches(&sample_event("esp32-door-01", "door.open", Severity::Info)));
        assert!(!filter.matches(&sample_event("esp32-door-02", "door.open", Severity::Warn)));
        assert!(!filter.matches(&sample_event("esp32-door-01", "net.outage", Severity::Warn)));
    }

    #[test]
    fn parse_severity_and_csv_list_work() {
        assert_eq!(parse_severity("WARN").unwrap(), Severity::Warn);
        assert_eq!(parse_severity("critical").unwrap(), Severity::Critical);
        assert!(parse_severity("fatal").is_err());

        assert_eq!(
            parse_csv_list(" door.open , , door.closed "),
            vec!["door.open", "door.closed"]
        );
        assert!(parse_csv_list(" , ").is_empty());
    }
}
