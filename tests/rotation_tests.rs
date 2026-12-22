use chrono::{Duration, Local, NaiveDate};
use evelog::models::{Severity, StoredEvent};
use evelog::retention::prune_expired_logs;
use evelog::writer::{events_jsonl_path, telemetry_csv_path, WriterActor, CSV_HEADER};
use serde_json::json;
use std::fs;
use tempfile::tempdir;
use tokio::sync::mpsc;

#[test]
fn pruner_deletes_expired_keeps_recent_and_ignores_unrelated() {
    let dir = tempdir().unwrap();
    let today = NaiveDate::from_ymd_opt(2026, 12, 22).unwrap();
    let today_str = today.format("%Y-%m-%d").to_string();
    let boundary_keep = (today - Duration::days(35)).format("%Y-%m-%d").to_string();
    let boundary_drop = (today - Duration::days(36)).format("%Y-%m-%d").to_string();

    let expired_jsonl = dir.path().join("events_2026-10-01.jsonl");
    let expired_csv = dir.path().join("telemetry_2026-10-01.csv");
    let boundary_drop_file = dir.path().join(format!("events_{boundary_drop}.jsonl"));
    let boundary_keep_file = dir.path().join(format!("events_{boundary_keep}.jsonl"));
    let today_file = dir.path().join(format!("events_{today_str}.jsonl"));
    let unrelated = dir.path().join("notes.txt");

    for path in [
        &expired_jsonl,
        &expired_csv,
        &boundary_drop_file,
        &boundary_keep_file,
        &today_file,
        &unrelated,
    ] {
        fs::write(path, "sample\n").unwrap();
    }

    let report = prune_expired_logs(dir.path(), today, 35).unwrap();
    assert_eq!(report.deleted.len(), 3);
    assert_eq!(report.kept, 2);
    assert_eq!(report.ignored, 1);

    assert!(!expired_jsonl.exists(), "expired JSONL must be deleted");
    assert!(!expired_csv.exists(), "expired CSV must be deleted");
    assert!(
        !boundary_drop_file.exists(),
        "file older than 35 days must be deleted"
    );
    assert!(
        boundary_keep_file.exists(),
        "file at exactly 35 days must be kept"
    );
    assert!(today_file.exists(), "today's file must remain");
    assert!(unrelated.exists(), "unrelated file must stay untouched");
}

#[test]
fn pruner_works_with_current_local_date() {
    let dir = tempdir().unwrap();
    let today = Local::now().date_naive();
    let today_str = today.format("%Y-%m-%d").to_string();
    let expired = dir.path().join("events_2026-10-01.jsonl");
    let current = dir.path().join(format!("events_{today_str}.jsonl"));
    let notes = dir.path().join("notes.txt");

    fs::write(&expired, "{}\n").unwrap();
    fs::write(&current, "{}\n").unwrap();
    fs::write(&notes, "keep me\n").unwrap();

    prune_expired_logs(dir.path(), today, 35).unwrap();

    assert!(!expired.exists());
    assert!(current.exists());
    assert!(notes.exists());
}

#[tokio::test]
async fn writer_rotates_daily_jsonl_and_csv_files() {
    let dir = tempdir().unwrap();
    let (tx, rx) = mpsc::channel(16);
    let writer = tokio::spawn(WriterActor::new(dir.path().to_path_buf(), true, rx).run());

    let day1_event = StoredEvent {
        received_at_utc: "2026-12-21T18:29:59.000Z".to_string(),
        received_at_local: "2026-12-21T23:59:59.000+05:30".to_string(),
        device: "esp32-dht-01".to_string(),
        event_type: "telemetry.env".to_string(),
        severity: Severity::Info,
        data: json!({ "temp_c": 22.0, "humidity_pct": 60.0 }),
    };
    let day2_event = StoredEvent {
        received_at_utc: "2026-12-21T18:30:01.000Z".to_string(),
        received_at_local: "2026-12-22T00:00:01.000+05:30".to_string(),
        device: "esp32-dht-01".to_string(),
        event_type: "telemetry.env".to_string(),
        severity: Severity::Info,
        data: json!({ "temp_c": 21.8, "humidity_pct": 61.2 }),
    };

    tx.send(day1_event).await.unwrap();
    tx.send(day2_event).await.unwrap();
    drop(tx);
    writer.await.unwrap();

    let day1_jsonl = fs::read_to_string(events_jsonl_path(dir.path(), "2026-12-21")).unwrap();
    let day2_jsonl = fs::read_to_string(events_jsonl_path(dir.path(), "2026-12-22")).unwrap();
    assert_eq!(day1_jsonl.lines().count(), 1);
    assert_eq!(day2_jsonl.lines().count(), 1);

    let day1_csv = fs::read_to_string(telemetry_csv_path(dir.path(), "2026-12-21")).unwrap();
    let day2_csv = fs::read_to_string(telemetry_csv_path(dir.path(), "2026-12-22")).unwrap();
    assert!(day1_csv.starts_with(CSV_HEADER));
    assert!(day2_csv.starts_with(CSV_HEADER));
    assert_eq!(day1_csv.lines().count(), 2);
    assert_eq!(day2_csv.lines().count(), 2);
}

#[tokio::test]
async fn writer_skips_csv_when_mirror_disabled() {
    let dir = tempdir().unwrap();
    let (tx, rx) = mpsc::channel(16);
    let writer = tokio::spawn(WriterActor::new(dir.path().to_path_buf(), false, rx).run());

    let event = StoredEvent {
        received_at_utc: "2026-12-22T02:55:00.000Z".to_string(),
        received_at_local: "2026-12-22T08:25:00.000+05:30".to_string(),
        device: "esp32-dht-01".to_string(),
        event_type: "telemetry.env".to_string(),
        severity: Severity::Info,
        data: json!({ "temp_c": 24.0, "humidity_pct": 50.0 }),
    };

    tx.send(event).await.unwrap();
    drop(tx);
    writer.await.unwrap();

    assert!(events_jsonl_path(dir.path(), "2026-12-22").exists());
    assert!(!telemetry_csv_path(dir.path(), "2026-12-22").exists());
}
