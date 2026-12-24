use crate::models::{StoredEvent, TELEMETRY_EVENT_TYPE};
use chrono::{Local, NaiveDate};
use serde_json::Value;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

pub const CSV_HEADER: &str = "timestamp,device,temp_c,humidity_pct\n";

/// Configuration rule for mirroring an event type to its own daily CSV file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvMirrorRule {
    pub event_type: String,
    pub file_prefix: String,
    pub fields: Vec<String>,
}

impl CsvMirrorRule {
    pub fn new(
        event_type: impl Into<String>,
        file_prefix: impl Into<String>,
        fields: Vec<String>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            file_prefix: file_prefix.into(),
            fields,
        }
    }

    /// Build the CSV header row (`timestamp,device,<fields...>\n`).
    pub fn header(&self) -> String {
        let mut cols = Vec::with_capacity(2 + self.fields.len());
        cols.push("timestamp".to_string());
        cols.push("device".to_string());
        for field in &self.fields {
            cols.push(escape_csv_field(field));
        }
        let mut header = cols.join(",");
        header.push('\n');
        header
    }

    pub fn path_for_date(&self, log_dir: &Path, date: &str) -> PathBuf {
        log_dir.join(format!("{}_{date}.csv", self.file_prefix))
    }
}

struct OpenDailyFile {
    date: String,
    file: File,
}

struct CsvMirrorState {
    rule: CsvMirrorRule,
    header: String,
    open_file: Option<OpenDailyFile>,
}

/// Single-writer actor that drains `StoredEvent` records from a bounded `mpsc` receiver,
/// writes daily rotated JSONL files, optionally mirrors `telemetry.env` and configured custom
/// event types to daily CSV files, and flushes immediately after every event.
pub struct WriterActor {
    log_dir: PathBuf,
    csv_mirror_enabled: bool,
    rx: mpsc::Receiver<StoredEvent>,
    jsonl_file: Option<OpenDailyFile>,
    csv_file: Option<OpenDailyFile>,
    extra_csv_mirrors: HashMap<String, CsvMirrorState>,
}

impl WriterActor {
    pub fn new(
        log_dir: PathBuf,
        csv_mirror_enabled: bool,
        rx: mpsc::Receiver<StoredEvent>,
    ) -> Self {
        Self::with_csv_mirrors(log_dir, csv_mirror_enabled, rx, Vec::new())
    }

    pub fn with_csv_mirrors(
        log_dir: PathBuf,
        csv_mirror_enabled: bool,
        rx: mpsc::Receiver<StoredEvent>,
        mirror_rules: Vec<CsvMirrorRule>,
    ) -> Self {
        let extra_csv_mirrors = mirror_rules
            .into_iter()
            .map(|rule| {
                let header = rule.header();
                let key = rule.event_type.clone();
                (
                    key,
                    CsvMirrorState {
                        rule,
                        header,
                        open_file: None,
                    },
                )
            })
            .collect();

        Self {
            log_dir,
            csv_mirror_enabled,
            rx,
            jsonl_file: None,
            csv_file: None,
            extra_csv_mirrors,
        }
    }

    pub async fn run(mut self) {
        tracing::info!(
            log_dir = %self.log_dir.display(),
            csv_mirror_enabled = self.csv_mirror_enabled,
            extra_csv_mirrors = self.extra_csv_mirrors.len(),
            "writer actor started"
        );

        let mut written_count: u64 = 0;

        while let Some(event) = self.rx.recv().await {
            if let Err(err) = self.write_event(&event).await {
                tracing::error!(
                    device = %event.device,
                    event_type = %event.event_type,
                    error = %err,
                    "failed to persist event"
                );
                // Drop cached handles so subsequent events attempt a clean reopen.
                self.jsonl_file = None;
                self.csv_file = None;
                for mirror in self.extra_csv_mirrors.values_mut() {
                    mirror.open_file = None;
                }
            } else {
                written_count += 1;
            }
        }

        // Ensure handles are flushed cleanly before exiting.
        if let Some(mut open) = self.jsonl_file.take() {
            if let Err(err) = open.file.flush().await {
                tracing::error!(error = %err, "failed to flush JSONL file during shutdown");
            }
        }
        if let Some(mut open) = self.csv_file.take() {
            if let Err(err) = open.file.flush().await {
                tracing::error!(error = %err, "failed to flush CSV file during shutdown");
            }
        }
        for mirror in self.extra_csv_mirrors.values_mut() {
            if let Some(mut open) = mirror.open_file.take() {
                if let Err(err) = open.file.flush().await {
                    tracing::error!(
                        event_type = %mirror.rule.event_type,
                        error = %err,
                        "failed to flush custom CSV mirror during shutdown"
                    );
                }
            }
        }

        tracing::info!(written_count, "writer actor drained queue and stopped");
    }

    pub async fn write_event(&mut self, event: &StoredEvent) -> io::Result<()> {
        let date = event_local_date(event);

        // 1. Append JSON line to events_YYYY-MM-DD.jsonl
        let mut line =
            serde_json::to_vec(event).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        line.push(b'\n');

        let jsonl_path = events_jsonl_path(&self.log_dir, &date);
        let jsonl = ensure_open_jsonl(&mut self.jsonl_file, &date, &jsonl_path).await?;
        jsonl.write_all(&line).await?;
        jsonl.flush().await?;

        // 2. Optionally mirror telemetry.env events to legacy telemetry_YYYY-MM-DD.csv
        if self.csv_mirror_enabled && event.event_type == TELEMETRY_EVENT_TYPE {
            let csv_path = telemetry_csv_path(&self.log_dir, &date);
            let csv = ensure_open_csv_with_header(&mut self.csv_file, &date, &csv_path, CSV_HEADER)
                .await?;
            let row = format_csv_row(event);
            csv.write_all(row.as_bytes()).await?;
            csv.flush().await?;
        }

        // 3. Optionally mirror configured custom event types to telemetry_<slug>_YYYY-MM-DD.csv
        if let Some(mirror) = self.extra_csv_mirrors.get_mut(&event.event_type) {
            let csv_path = mirror.rule.path_for_date(&self.log_dir, &date);
            let csv = ensure_open_csv_with_header(
                &mut mirror.open_file,
                &date,
                &csv_path,
                &mirror.header,
            )
            .await?;
            let row = format_csv_row_for_fields(event, &mirror.rule.fields);
            csv.write_all(row.as_bytes()).await?;
            csv.flush().await?;
        }

        Ok(())
    }
}

pub fn events_jsonl_path(log_dir: &Path, date: &str) -> PathBuf {
    log_dir.join(format!("events_{date}.jsonl"))
}

pub fn telemetry_csv_path(log_dir: &Path, date: &str) -> PathBuf {
    log_dir.join(format!("telemetry_{date}.csv"))
}

fn event_local_date(event: &StoredEvent) -> String {
    if event.received_at_local.len() >= 10 {
        let prefix = &event.received_at_local[..10];
        if NaiveDate::parse_from_str(prefix, "%Y-%m-%d").is_ok() {
            return prefix.to_string();
        }
    }
    Local::now().format("%Y-%m-%d").to_string()
}

async fn ensure_open_jsonl<'a>(
    slot: &'a mut Option<OpenDailyFile>,
    date: &str,
    path: &Path,
) -> io::Result<&'a mut File> {
    let needs_reopen = match slot {
        Some(open) => open.date != date,
        None => true,
    };

    if needs_reopen {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?;
        *slot = Some(OpenDailyFile {
            date: date.to_string(),
            file,
        });
    }

    Ok(&mut slot.as_mut().expect("slot just populated").file)
}

async fn ensure_open_csv_with_header<'a>(
    slot: &'a mut Option<OpenDailyFile>,
    date: &str,
    path: &Path,
    header: &str,
) -> io::Result<&'a mut File> {
    let needs_reopen = match slot {
        Some(open) => open.date != date,
        None => true,
    };

    if needs_reopen {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?;
        let is_empty = file.metadata().await?.len() == 0;
        if is_empty {
            file.write_all(header.as_bytes()).await?;
            file.flush().await?;
        }
        *slot = Some(OpenDailyFile {
            date: date.to_string(),
            file,
        });
    }

    Ok(&mut slot.as_mut().expect("slot just populated").file)
}

/// Format a single `telemetry.env` event as a CSV row matching `CSV_HEADER`.
pub fn format_csv_row(event: &StoredEvent) -> String {
    let temp_c = extract_csv_value(&event.data, "temp_c");
    let humidity_pct = extract_csv_value(&event.data, "humidity_pct");
    format!(
        "{},{},{},{}\n",
        escape_csv_field(&event.received_at_local),
        escape_csv_field(&event.device),
        escape_csv_field(&temp_c),
        escape_csv_field(&humidity_pct),
    )
}

/// Format an event as a CSV row with `timestamp,device,<fields...>\n`.
pub fn format_csv_row_for_fields(event: &StoredEvent, fields: &[String]) -> String {
    let mut cols = Vec::with_capacity(2 + fields.len());
    cols.push(escape_csv_field(&event.received_at_local));
    cols.push(escape_csv_field(&event.device));
    for field in fields {
        let val = extract_csv_value(&event.data, field);
        cols.push(escape_csv_field(&val));
    }
    let mut row = cols.join(",");
    row.push('\n');
    row
}

fn extract_csv_value(data: &Value, key: &str) -> String {
    match data.get(key) {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn escape_csv_field(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Severity;
    use serde_json::json;

    #[test]
    fn csv_row_formats_numeric_and_missing_fields() {
        let event = StoredEvent {
            received_at_utc: "2026-12-22T02:55:00.123Z".to_string(),
            received_at_local: "2026-12-22T08:25:00.123+05:30".to_string(),
            device: "esp32-dht22-01".to_string(),
            event_type: TELEMETRY_EVENT_TYPE.to_string(),
            severity: Severity::Info,
            data: json!({"temp_c": 26.4, "humidity_pct": 58.2}),
        };
        assert_eq!(
            format_csv_row(&event),
            "2026-12-22T08:25:00.123+05:30,esp32-dht22-01,26.4,58.2\n"
        );

        let partial = StoredEvent {
            data: json!({"temp_c": 21.0}),
            ..event
        };
        assert_eq!(
            format_csv_row(&partial),
            "2026-12-22T08:25:00.123+05:30,esp32-dht22-01,21.0,\n"
        );
    }

    #[test]
    fn csv_escapes_special_characters() {
        let event = StoredEvent {
            received_at_utc: "2026-12-22T02:55:00.123Z".to_string(),
            received_at_local: "2026-12-22T08:25:00.123+05:30".to_string(),
            device: "node,\"a\"".to_string(),
            event_type: TELEMETRY_EVENT_TYPE.to_string(),
            severity: Severity::Info,
            data: json!({"temp_c": "22,5", "humidity_pct": 50}),
        };
        assert_eq!(
            format_csv_row(&event),
            "2026-12-22T08:25:00.123+05:30,\"node,\"\"a\"\"\",\"22,5\",50\n"
        );
    }

    #[test]
    fn custom_mirror_header_and_row_format_correctly() {
        let rule = CsvMirrorRule::new(
            "telemetry.power",
            "telemetry_power",
            vec![
                "voltage_v".to_string(),
                "current_a".to_string(),
                "note".to_string(),
            ],
        );
        assert_eq!(rule.header(), "timestamp,device,voltage_v,current_a,note\n");

        let event = StoredEvent {
            received_at_utc: "2026-12-24T16:30:00.000Z".to_string(),
            received_at_local: "2026-12-24T22:00:00.000+05:30".to_string(),
            device: "esp32-ups-01".to_string(),
            event_type: "telemetry.power".to_string(),
            severity: Severity::Info,
            data: json!({"voltage_v": 12.4, "note": "on, battery"}),
        };
        assert_eq!(
            format_csv_row_for_fields(&event, &rule.fields),
            "2026-12-24T22:00:00.000+05:30,esp32-ups-01,12.4,,\"on, battery\"\n"
        );
    }
}
