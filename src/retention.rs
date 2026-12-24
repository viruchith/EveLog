use crate::config::MAX_CSV_MIRROR_SLUG_LEN;
use chrono::{Duration as ChronoDuration, Local, NaiveDate};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PruneReport {
    pub deleted: Vec<PathBuf>,
    pub kept: usize,
    pub ignored: usize,
}

/// Strictly parse the `YYYY-MM-DD` date embedded in supported rotated log filenames:
/// - `events_YYYY-MM-DD.jsonl`
/// - `telemetry_YYYY-MM-DD.csv`
/// - `telemetry_<slug>_YYYY-MM-DD.csv` (where `<slug>` is 1..=32 ASCII `[a-z0-9-]+`)
///
/// Returns `None` for any unrelated filename or non-strict date format.
pub fn parse_log_file_date(file_name: &str) -> Option<NaiveDate> {
    let date_part = if let Some(rest) = file_name.strip_prefix("events_") {
        rest.strip_suffix(".jsonl")?
    } else {
        let rest = file_name.strip_prefix("telemetry_")?;
        let inner = rest.strip_suffix(".csv")?;
        if is_strict_iso_date(inner) {
            inner
        } else {
            let (slug, date) = inner.split_once('_')?;
            if !is_valid_mirror_slug(slug) {
                return None;
            }
            date
        }
    };

    if !is_strict_iso_date(date_part) {
        return None;
    }

    NaiveDate::parse_from_str(date_part, "%Y-%m-%d").ok()
}

fn is_valid_mirror_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug.len() <= MAX_CSV_MIRROR_SLUG_LEN
        && !slug.starts_with('-')
        && !slug.ends_with('-')
        && slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_strict_iso_date(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit)
}

/// Delete rotated log files in `log_dir` whose filename date is strictly older than
/// `today - retention_days`. Unrelated files and directories are never touched.
pub fn prune_expired_logs(
    log_dir: &Path,
    today: NaiveDate,
    retention_days: u64,
) -> io::Result<PruneReport> {
    let mut report = PruneReport::default();

    let retention_i64 = i64::try_from(retention_days).unwrap_or(i64::MAX);
    let cutoff = match ChronoDuration::try_days(retention_i64)
        .and_then(|dur| today.checked_sub_signed(dur))
    {
        Some(date) => date,
        None => {
            // Retention window extends earlier than NaiveDate::MIN; nothing can expire.
            return Ok(report);
        }
    };

    // nosemgrep: rust.actix.path-traversal.tainted-path.tainted-path -- log_dir is operator-configured and only strictly dated regular files are deleted.
    for entry_result in fs::read_dir(log_dir)? {
        let entry = entry_result?;
        let file_type = entry.file_type()?;
        if !file_type.is_file() {
            report.ignored += 1;
            continue;
        }

        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            report.ignored += 1;
            continue;
        };

        let Some(file_date) = parse_log_file_date(&name) else {
            report.ignored += 1;
            continue;
        };

        if file_date < cutoff {
            let path = entry.path();
            fs::remove_file(&path)?;
            report.deleted.push(path);
        } else {
            report.kept += 1;
        }
    }

    Ok(report)
}

/// Background loop that runs retention pruning once immediately at startup and then
/// every `interval`, exiting cleanly when `shutdown` flips to `true`.
pub async fn run_retention_loop(
    log_dir: PathBuf,
    retention_days: u64,
    interval: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    tracing::info!(
        log_dir = %log_dir.display(),
        retention_days,
        interval_secs = interval.as_secs(),
        "retention pruner started"
    );

    run_once(&log_dir, retention_days);

    let mut ticker = tokio::time::interval(interval);
    // Consume the immediate first tick so we wait a full interval after the startup run.
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                run_once(&log_dir, retention_days);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    tracing::info!("retention pruner stopped");
                    break;
                }
            }
        }
    }
}

fn run_once(log_dir: &Path, retention_days: u64) {
    let today = Local::now().date_naive();
    match prune_expired_logs(log_dir, today, retention_days) {
        Ok(report) => {
            if !report.deleted.is_empty() {
                tracing::info!(
                    deleted = report.deleted.len(),
                    kept = report.kept,
                    "retention prune removed expired log files"
                );
            } else {
                tracing::debug!(kept = report.kept, "retention prune found no expired files");
            }
        }
        Err(err) => {
            tracing::error!(
                log_dir = %log_dir.display(),
                error = %err,
                "retention prune failed"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_filenames_strictly() {
        assert_eq!(
            parse_log_file_date("events_2026-12-22.jsonl"),
            NaiveDate::from_ymd_opt(2026, 12, 22)
        );
        assert_eq!(
            parse_log_file_date("telemetry_2026-01-05.csv"),
            NaiveDate::from_ymd_opt(2026, 1, 5)
        );
        assert_eq!(
            parse_log_file_date("telemetry_power_2026-12-24.csv"),
            NaiveDate::from_ymd_opt(2026, 12, 24)
        );
        assert_eq!(
            parse_log_file_date("telemetry_battery-status_2026-12-24.csv"),
            NaiveDate::from_ymd_opt(2026, 12, 24)
        );
    }

    #[test]
    fn rejects_invalid_or_unrelated_filenames() {
        assert_eq!(parse_log_file_date("events_2026-1-5.jsonl"), None);
        assert_eq!(parse_log_file_date("events_2026-13-01.jsonl"), None);
        assert_eq!(parse_log_file_date("events_2026-12-22.csv"), None);
        assert_eq!(parse_log_file_date("telemetry_2026-12-22.jsonl"), None);
        assert_eq!(parse_log_file_date("events_2026-12-22.jsonl.bak"), None);
        assert_eq!(parse_log_file_date("notes.txt"), None);
        assert_eq!(parse_log_file_date("events_abcd-ef-gh.jsonl"), None);
        assert_eq!(
            parse_log_file_date("telemetry_bad_slug_2026-12-24.csv"),
            None
        );
        assert_eq!(parse_log_file_date("telemetry__2026-12-24.csv"), None);
        assert_eq!(parse_log_file_date("telemetry_-bad_2026-12-24.csv"), None);
        assert_eq!(parse_log_file_date("telemetry_BAD_2026-12-24.csv"), None);
        assert_eq!(parse_log_file_date("telemetry_../etc_2026-12-24.csv"), None);
    }
}
