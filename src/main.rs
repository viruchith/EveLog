use evelog::api::{build_router, AppState};
use evelog::config::{Config, DEFAULT_CONFIG_PATH};
use evelog::mqtt::{MqttPublisher, MqttWorker};
use evelog::retention::run_retention_loop;
use evelog::sse::SseHub;
use evelog::webhooks::{WebhookDispatcher, WebhookWorker};
use evelog::writer::WriterActor;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tracing_subscriber::EnvFilter;

#[derive(Debug, PartialEq, Eq)]
enum CliAction {
    Run {
        config_path: PathBuf,
        explicit_path: bool,
    },
    Help,
}

fn parse_args<I>(args: I) -> Result<CliAction, String>
where
    I: IntoIterator<Item = String>,
{
    let mut config_path = PathBuf::from(DEFAULT_CONFIG_PATH);
    let mut explicit_path = false;
    let mut iter = args.into_iter().skip(1);

    while let Some(arg) = iter.next() {
        if arg == "--help" || arg == "-h" {
            return Ok(CliAction::Help);
        } else if arg == "--config" {
            let value = iter
                .next()
                .ok_or_else(|| "missing path after --config".to_string())?;
            config_path = PathBuf::from(value);
            explicit_path = true;
        } else if let Some(value) = arg.strip_prefix("--config=") {
            if value.is_empty() {
                return Err("empty path provided to --config=".to_string());
            }
            config_path = PathBuf::from(value);
            explicit_path = true;
        } else {
            return Err(format!("unknown argument: {arg}"));
        }
    }

    Ok(CliAction::Run {
        config_path,
        explicit_path,
    })
}

fn print_usage() {
    eprintln!(
        "EveLog (evelog) {}\n\nUsage:\n  evelog [--config <path>]\n\nOptions:\n  --config <path>  Path to TOML config file (default: {DEFAULT_CONFIG_PATH})\n  -h, --help       Show this help message",
        env!("CARGO_PKG_VERSION")
    );
}

#[tokio::main]
async fn main() -> ExitCode {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    // nosemgrep: rust.lang.security.args.args -- parse_args skips argv[0] and only parses --config/--help.
    let (config_path, explicit_path) = match parse_args(std::env::args()) {
        Ok(CliAction::Help) => {
            print_usage();
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run {
            config_path,
            explicit_path,
        }) => (config_path, explicit_path),
        Err(err) => {
            eprintln!("error: {err}");
            print_usage();
            return ExitCode::from(2);
        }
    };

    let config = match Config::load(&config_path, explicit_path) {
        Ok(cfg) => cfg,
        Err(err) => {
            tracing::error!(error = %err, "configuration error");
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = config.ensure_log_dir_writable() {
        tracing::error!(error = %err, "storage initialization error");
        return ExitCode::FAILURE;
    }

    let listener = match TcpListener::bind(&config.bind_addr).await {
        Ok(l) => l,
        Err(err) => {
            tracing::error!(bind_addr = %config.bind_addr, error = %err, "failed to bind TCP listener");
            return ExitCode::FAILURE;
        }
    };

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        config = ?config,
        "starting EveLog"
    );

    let (tx, rx) = mpsc::channel(config.queue_capacity);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let writer_handle = tokio::spawn(
        WriterActor::with_csv_mirrors(
            config.log_dir.clone(),
            config.csv_mirror_enabled,
            rx,
            config.resolved_csv_mirrors(),
        )
        .run(),
    );

    let retention_handle = tokio::spawn(run_retention_loop(
        config.log_dir.clone(),
        config.retention_days,
        Duration::from_secs(config.prune_interval_secs),
        shutdown_rx.clone(),
    ));

    let auth_tokens = config.resolved_auth_tokens();
    let mut state = AppState::with_tokens(tx, auth_tokens, config.queue_capacity);

    if config.sse.enabled {
        tracing::info!(
            buffer_capacity = config.sse.buffer_capacity,
            max_subscribers = config.sse.max_subscribers,
            keepalive_secs = config.sse.keepalive_secs,
            "SSE event stream enabled at GET /events/stream"
        );
        state = state.with_sse(SseHub::new(
            config.sse.buffer_capacity,
            config.sse.max_subscribers,
            config.sse.keepalive_secs,
            shutdown_rx,
        ));
    }

    let webhook_handle = if config.webhooks.enabled {
        let targets = config.resolved_webhook_targets();
        let (wh_tx, wh_rx) = mpsc::channel(config.webhooks.queue_capacity);
        let worker = match WebhookWorker::new(targets, wh_rx) {
            Ok(w) => w,
            Err(err) => {
                tracing::error!(error = %err, "failed to initialize webhook HTTP client");
                return ExitCode::FAILURE;
            }
        };
        state = state.with_webhooks(WebhookDispatcher::new(wh_tx));
        Some(tokio::spawn(worker.run()))
    } else {
        None
    };

    let mqtt_handle = if config.mqtt.enabled {
        let mqtt_cfg = config.resolved_mqtt_config();
        let (mq_tx, mq_rx) = mpsc::channel(mqtt_cfg.queue_capacity);
        let worker = MqttWorker::new(&mqtt_cfg, mq_rx);
        state = state.with_mqtt(MqttPublisher::new(mq_tx));
        Some(tokio::spawn(worker.run()))
    } else {
        None
    };

    let app = build_router(state, config.max_body_bytes);

    let serve_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    if let Err(err) = &serve_result {
        tracing::error!(error = %err, "HTTP server exited with error");
    }

    // `app` (and its cloned `AppState` / `mpsc::Sender`) has been dropped by `axum::serve`,
    // allowing the writer actor to drain all remaining queued events and flush to disk.
    let _ = shutdown_tx.send(true);

    if let Err(err) = writer_handle.await {
        tracing::error!(error = %err, "writer task panicked");
    }
    if let Err(err) = retention_handle.await {
        tracing::error!(error = %err, "retention task panicked");
    }

    let drain_timeout = Duration::from_secs(5);
    if let Some(handle) = webhook_handle {
        match tokio::time::timeout(drain_timeout, handle).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::error!(error = %err, "webhook task panicked"),
            Err(_) => tracing::warn!("webhook worker drain timed out during shutdown"),
        }
    }
    if let Some(handle) = mqtt_handle {
        match tokio::time::timeout(drain_timeout, handle).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::error!(error = %err, "MQTT task panicked"),
            Err(_) => tracing::warn!("MQTT worker drain timed out during shutdown"),
        }
    }

    if serve_result.is_err() {
        return ExitCode::FAILURE;
    }

    tracing::info!("EveLog shutdown complete");
    ExitCode::SUCCESS
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to install SIGINT handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received SIGINT, shutting down gracefully"),
        _ = terminate => tracing::info!("received SIGTERM, shutting down gracefully"),
    }
}
