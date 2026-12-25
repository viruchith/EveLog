use crate::auth::ClientToken;
use crate::filter::EventFilter;
use crate::models::{Severity, MAX_IDENTIFIER_LEN, TELEMETRY_EVENT_TYPE};
use crate::mqtt::MqttWorkerConfig;
use crate::webhooks::WebhookTarget;
use crate::writer::CsvMirrorRule;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const DEFAULT_CONFIG_PATH: &str = "config.toml";
pub const DEFAULT_BIND_ADDR: &str = "0.0.0.0:8080";
pub const DEFAULT_LOG_DIR: &str = "/home/dietpi/evelog/logs";
pub const DEFAULT_RETENTION_DAYS: u64 = 35;
pub const DEFAULT_QUEUE_CAPACITY: usize = 1024;
pub const DEFAULT_MAX_BODY_BYTES: usize = 65_536;
pub const DEFAULT_CSV_MIRROR_ENABLED: bool = true;
pub const DEFAULT_PRUNE_INTERVAL_SECS: u64 = 3600;
pub const DEFAULT_TOKEN_LABEL: &str = "default";
pub const MAX_CSV_MIRROR_SLUG_LEN: usize = 32;
pub const DEFAULT_SSE_BUFFER_CAPACITY: usize = 256;
pub const DEFAULT_SSE_MAX_SUBSCRIBERS: usize = 32;
pub const DEFAULT_SSE_KEEPALIVE_SECS: u64 = 15;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SseConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_sse_buffer_capacity")]
    pub buffer_capacity: usize,
    #[serde(default = "default_sse_max_subscribers")]
    pub max_subscribers: usize,
    #[serde(default = "default_sse_keepalive_secs")]
    pub keepalive_secs: u64,
}

impl Default for SseConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            buffer_capacity: default_sse_buffer_capacity(),
            max_subscribers: default_sse_max_subscribers(),
            keepalive_secs: default_sse_keepalive_secs(),
        }
    }
}

fn default_sse_buffer_capacity() -> usize {
    DEFAULT_SSE_BUFFER_CAPACITY
}

fn default_sse_max_subscribers() -> usize {
    DEFAULT_SSE_MAX_SUBSCRIBERS
}

fn default_sse_keepalive_secs() -> u64 {
    DEFAULT_SSE_KEEPALIVE_SECS
}

pub const DEFAULT_WEBHOOKS_QUEUE_CAPACITY: usize = 256;
pub const DEFAULT_WEBHOOK_TIMEOUT_SECS: u64 = 5;
pub const DEFAULT_WEBHOOK_MAX_RETRIES: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct WebhooksConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_webhooks_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default)]
    pub targets: Vec<WebhookTargetConfig>,
}

impl Default for WebhooksConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            queue_capacity: default_webhooks_queue_capacity(),
            targets: Vec::new(),
        }
    }
}

fn default_webhooks_queue_capacity() -> usize {
    DEFAULT_WEBHOOKS_QUEUE_CAPACITY
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct WebhookTargetConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub devices: Vec<String>,
    #[serde(default)]
    pub types: Vec<String>,
    #[serde(default)]
    pub type_prefixes: Vec<String>,
    #[serde(default)]
    pub min_severity: Severity,
    #[serde(default = "default_webhook_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_webhook_max_retries")]
    pub max_retries: u32,
    #[serde(default)]
    pub bearer_token: String,
    #[serde(default)]
    pub hmac_secret: String,
}

impl fmt::Debug for WebhookTargetConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookTargetConfig")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("devices", &self.devices)
            .field("types", &self.types)
            .field("type_prefixes", &self.type_prefixes)
            .field("min_severity", &self.min_severity)
            .field("timeout_secs", &self.timeout_secs)
            .field("max_retries", &self.max_retries)
            .field(
                "bearer_token",
                &if self.bearer_token.is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .field(
                "hmac_secret",
                &if self.hmac_secret.is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .finish()
    }
}

fn default_webhook_timeout_secs() -> u64 {
    DEFAULT_WEBHOOK_TIMEOUT_SECS
}

fn default_webhook_max_retries() -> u32 {
    DEFAULT_WEBHOOK_MAX_RETRIES
}

pub const DEFAULT_MQTT_PORT: u16 = 1883;
pub const DEFAULT_MQTT_CLIENT_ID: &str = "evelog";
pub const DEFAULT_MQTT_TOPIC_PREFIX: &str = "evelog";
pub const DEFAULT_MQTT_QOS: u8 = 1;
pub const DEFAULT_MQTT_QUEUE_CAPACITY: usize = 256;

#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct MqttConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub host: String,
    #[serde(default = "default_mqtt_port")]
    pub port: u16,
    #[serde(default = "default_mqtt_client_id")]
    pub client_id: String,
    #[serde(default = "default_mqtt_topic_prefix")]
    pub topic_prefix: String,
    #[serde(default = "default_mqtt_qos")]
    pub qos: u8,
    #[serde(default)]
    pub retain: bool,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub use_tls: bool,
    #[serde(default = "default_mqtt_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default)]
    pub devices: Vec<String>,
    #[serde(default)]
    pub types: Vec<String>,
    #[serde(default)]
    pub type_prefixes: Vec<String>,
    #[serde(default)]
    pub min_severity: Severity,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: String::new(),
            port: default_mqtt_port(),
            client_id: default_mqtt_client_id(),
            topic_prefix: default_mqtt_topic_prefix(),
            qos: default_mqtt_qos(),
            retain: false,
            username: String::new(),
            password: String::new(),
            use_tls: false,
            queue_capacity: default_mqtt_queue_capacity(),
            devices: Vec::new(),
            types: Vec::new(),
            type_prefixes: Vec::new(),
            min_severity: Severity::Debug,
        }
    }
}

impl fmt::Debug for MqttConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttConfig")
            .field("enabled", &self.enabled)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("client_id", &self.client_id)
            .field("topic_prefix", &self.topic_prefix)
            .field("qos", &self.qos)
            .field("retain", &self.retain)
            .field("username", &self.username)
            .field(
                "password",
                &if self.password.is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .field("use_tls", &self.use_tls)
            .field("queue_capacity", &self.queue_capacity)
            .field("devices", &self.devices)
            .field("types", &self.types)
            .field("type_prefixes", &self.type_prefixes)
            .field("min_severity", &self.min_severity)
            .finish()
    }
}

fn default_mqtt_port() -> u16 {
    DEFAULT_MQTT_PORT
}

fn default_mqtt_client_id() -> String {
    DEFAULT_MQTT_CLIENT_ID.to_string()
}

fn default_mqtt_topic_prefix() -> String {
    DEFAULT_MQTT_TOPIC_PREFIX.to_string()
}

fn default_mqtt_qos() -> u8 {
    DEFAULT_MQTT_QOS
}

fn default_mqtt_queue_capacity() -> usize {
    DEFAULT_MQTT_QUEUE_CAPACITY
}

#[derive(Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    #[serde(default = "default_log_dir")]
    pub log_dir: PathBuf,
    #[serde(default)]
    pub auth_token: String,
    #[serde(default)]
    pub auth_tokens: BTreeMap<String, String>,
    #[serde(default = "default_retention_days")]
    pub retention_days: u64,
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(default = "default_csv_mirror_enabled")]
    pub csv_mirror_enabled: bool,
    #[serde(default)]
    pub csv_mirrors: BTreeMap<String, Vec<String>>,
    #[serde(default = "default_prune_interval_secs")]
    pub prune_interval_secs: u64,
    #[serde(default)]
    pub sse: SseConfig,
    #[serde(default)]
    pub webhooks: WebhooksConfig,
    #[serde(default)]
    pub mqtt: MqttConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
            log_dir: default_log_dir(),
            auth_token: String::new(),
            auth_tokens: BTreeMap::new(),
            retention_days: default_retention_days(),
            queue_capacity: default_queue_capacity(),
            max_body_bytes: default_max_body_bytes(),
            csv_mirror_enabled: default_csv_mirror_enabled(),
            csv_mirrors: BTreeMap::new(),
            prune_interval_secs: default_prune_interval_secs(),
            sse: SseConfig::default(),
            webhooks: WebhooksConfig::default(),
            mqtt: MqttConfig::default(),
        }
    }
}

/// Custom `Debug` implementation that redacts all token values so secrets are never logged.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted_tokens: BTreeMap<&str, &str> = self
            .auth_tokens
            .keys()
            .map(|label| (label.as_str(), "<redacted>"))
            .collect();

        f.debug_struct("Config")
            .field("bind_addr", &self.bind_addr)
            .field("log_dir", &self.log_dir)
            .field(
                "auth_token",
                &if self.auth_token.is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .field("auth_tokens", &redacted_tokens)
            .field("retention_days", &self.retention_days)
            .field("queue_capacity", &self.queue_capacity)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("csv_mirror_enabled", &self.csv_mirror_enabled)
            .field("csv_mirrors", &self.csv_mirrors)
            .field("prune_interval_secs", &self.prune_interval_secs)
            .field("sse", &self.sse)
            .field("webhooks", &self.webhooks)
            .field("mqtt", &self.mqtt)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

fn default_bind_addr() -> String {
    DEFAULT_BIND_ADDR.to_string()
}

fn default_log_dir() -> PathBuf {
    PathBuf::from(DEFAULT_LOG_DIR)
}

fn default_retention_days() -> u64 {
    DEFAULT_RETENTION_DAYS
}

fn default_queue_capacity() -> usize {
    DEFAULT_QUEUE_CAPACITY
}

fn default_max_body_bytes() -> usize {
    DEFAULT_MAX_BODY_BYTES
}

fn default_csv_mirror_enabled() -> bool {
    DEFAULT_CSV_MIRROR_ENABLED
}

fn default_prune_interval_secs() -> u64 {
    DEFAULT_PRUNE_INTERVAL_SECS
}

impl Config {
    /// Load configuration from a TOML file and apply `EVELOG_*` environment overrides.
    ///
    /// When `explicit_path` is `false` and the default config file does not exist, defaults are
    /// used and environment overrides are applied. When `explicit_path` is `true`, the file must
    /// exist and be readable.
    pub fn load(config_path: &Path, explicit_path: bool) -> Result<Self, ConfigError> {
        let env_map: HashMap<String, String> = std::env::vars().collect();
        Self::load_with_env(config_path, explicit_path, &env_map)
    }

    pub fn load_with_env(
        config_path: &Path,
        explicit_path: bool,
        env: &HashMap<String, String>,
    ) -> Result<Self, ConfigError> {
        let mut config = if config_path.exists() {
            let content = fs::read_to_string(config_path).map_err(|e| {
                ConfigError(format!(
                    "failed to read config file '{}': {e}",
                    config_path.display()
                ))
            })?;
            toml::from_str::<Config>(&content).map_err(|e| {
                ConfigError(format!(
                    "failed to parse config file '{}': {e}",
                    config_path.display()
                ))
            })?
        } else if explicit_path {
            return Err(ConfigError(format!(
                "config file '{}' not found",
                config_path.display()
            )));
        } else {
            Config::default()
        };

        config.apply_env_overrides(env)?;
        config.validate()?;
        Ok(config)
    }

    fn apply_env_overrides(&mut self, env: &HashMap<String, String>) -> Result<(), ConfigError> {
        if let Some(val) = env.get("EVELOG_BIND_ADDR") {
            self.bind_addr = val.clone();
        }
        if let Some(val) = env.get("EVELOG_LOG_DIR") {
            self.log_dir = PathBuf::from(val);
        }
        if let Some(val) = env.get("EVELOG_AUTH_TOKEN") {
            self.auth_token = val.clone();
        }
        if let Some(val) = env.get("EVELOG_AUTH_TOKENS") {
            self.auth_tokens = parse_env_auth_tokens(val)?;
        }
        if let Some(val) = env.get("EVELOG_RETENTION_DAYS") {
            self.retention_days = parse_env_u64("EVELOG_RETENTION_DAYS", val)?;
        }
        if let Some(val) = env.get("EVELOG_QUEUE_CAPACITY") {
            self.queue_capacity = parse_env_usize("EVELOG_QUEUE_CAPACITY", val)?;
        }
        if let Some(val) = env.get("EVELOG_MAX_BODY_BYTES") {
            self.max_body_bytes = parse_env_usize("EVELOG_MAX_BODY_BYTES", val)?;
        }
        if let Some(val) = env.get("EVELOG_CSV_MIRROR") {
            self.csv_mirror_enabled = parse_env_bool("EVELOG_CSV_MIRROR", val)?;
        }
        if let Some(val) = env.get("EVELOG_PRUNE_INTERVAL_SECS") {
            self.prune_interval_secs = parse_env_u64("EVELOG_PRUNE_INTERVAL_SECS", val)?;
        }
        if let Some(val) = env.get("EVELOG_SSE_ENABLED") {
            self.sse.enabled = parse_env_bool("EVELOG_SSE_ENABLED", val)?;
        }
        if let Some(val) = env.get("EVELOG_WEBHOOKS_ENABLED") {
            self.webhooks.enabled = parse_env_bool("EVELOG_WEBHOOKS_ENABLED", val)?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_ENABLED") {
            self.mqtt.enabled = parse_env_bool("EVELOG_MQTT_ENABLED", val)?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_HOST") {
            self.mqtt.host = val.clone();
        }
        if let Some(val) = env.get("EVELOG_MQTT_PORT") {
            self.mqtt.port = val.trim().parse::<u16>().map_err(|e| {
                ConfigError(format!(
                    "invalid integer for EVELOG_MQTT_PORT: '{val}' ({e})"
                ))
            })?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_USERNAME") {
            self.mqtt.username = val.clone();
        }
        if let Some(val) = env.get("EVELOG_MQTT_PASSWORD") {
            self.mqtt.password = val.clone();
        }
        if let Some(val) = env.get("EVELOG_WEBHOOKS_ENABLED") {
            self.webhooks.enabled = parse_env_bool("EVELOG_WEBHOOKS_ENABLED", val)?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_ENABLED") {
            self.mqtt.enabled = parse_env_bool("EVELOG_MQTT_ENABLED", val)?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_HOST") {
            self.mqtt.host = val.clone();
        }
        if let Some(val) = env.get("EVELOG_MQTT_PORT") {
            self.mqtt.port = val.trim().parse::<u16>().map_err(|e| {
                ConfigError(format!(
                    "invalid integer for EVELOG_MQTT_PORT: '{val}' ({e})"
                ))
            })?;
        }
        if let Some(val) = env.get("EVELOG_MQTT_USERNAME") {
            self.mqtt.username = val.clone();
        }
        if let Some(val) = env.get("EVELOG_MQTT_PASSWORD") {
            self.mqtt.password = val.clone();
        }
        Ok(())
    }

    /// Resolve the configured single `auth_token` and named `[auth_tokens]` map into a flat list.
    pub fn resolved_auth_tokens(&self) -> Vec<ClientToken> {
        let mut tokens =
            Vec::with_capacity(usize::from(!self.auth_token.is_empty()) + self.auth_tokens.len());
        if !self.auth_token.is_empty() {
            tokens.push(ClientToken::new(DEFAULT_TOKEN_LABEL, &self.auth_token));
        }
        for (label, token) in &self.auth_tokens {
            tokens.push(ClientToken::new(label, token));
        }
        tokens
    }

    /// Resolve configured `[csv_mirrors]` into validated [`CsvMirrorRule`] definitions.
    pub fn resolved_csv_mirrors(&self) -> Vec<CsvMirrorRule> {
        self.csv_mirrors
            .iter()
            .map(|(event_type, fields)| {
                let slug = csv_mirror_slug(event_type);
                let trimmed_fields = fields.iter().map(|f| f.trim().to_string()).collect();
                CsvMirrorRule::new(
                    event_type.trim().to_string(),
                    format!("telemetry_{slug}"),
                    trimmed_fields,
                )
            })
            .collect()
    }

    /// Resolve configured `[[webhooks.targets]]` into compiled [`WebhookTarget`] entries.
    pub fn resolved_webhook_targets(&self) -> Vec<WebhookTarget> {
        self.webhooks
            .targets
            .iter()
            .map(|t| WebhookTarget {
                name: t.name.trim().to_string(),
                url: t.url.trim().to_string(),
                filter: EventFilter {
                    devices: t.devices.clone(),
                    types: t.types.clone(),
                    type_prefixes: t.type_prefixes.clone(),
                    min_severity: t.min_severity,
                },
                timeout: Duration::from_secs(t.timeout_secs),
                max_retries: t.max_retries,
                bearer_token: non_empty_opt(&t.bearer_token),
                hmac_secret: non_empty_opt(&t.hmac_secret),
            })
            .collect()
    }

    /// Resolve configured `[mqtt]` settings into an [`MqttWorkerConfig`].
    pub fn resolved_mqtt_config(&self) -> MqttWorkerConfig {
        MqttWorkerConfig {
            host: self.mqtt.host.trim().to_string(),
            port: self.mqtt.port,
            client_id: self.mqtt.client_id.trim().to_string(),
            topic_prefix: self.mqtt.topic_prefix.trim().to_string(),
            qos: self.mqtt.qos,
            retain: self.mqtt.retain,
            username: non_empty_opt(&self.mqtt.username),
            password: non_empty_opt(&self.mqtt.password),
            use_tls: self.mqtt.use_tls,
            queue_capacity: self.mqtt.queue_capacity,
            filter: EventFilter {
                devices: self.mqtt.devices.clone(),
                types: self.mqtt.types.clone(),
                type_prefixes: self.mqtt.type_prefixes.clone(),
                min_severity: self.mqtt.min_severity,
            },
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let has_legacy_token = !self.auth_token.is_empty();
        if has_legacy_token && self.auth_token.trim().is_empty() {
            return Err(ConfigError(
                "auth_token must not be blank or whitespace-only".to_string(),
            ));
        }

        if !has_legacy_token && self.auth_tokens.is_empty() {
            return Err(ConfigError(
                "at least one auth token is required (set auth_token, [auth_tokens], EVELOG_AUTH_TOKEN, or EVELOG_AUTH_TOKENS)"
                    .to_string(),
            ));
        }

        let mut seen_tokens = HashSet::new();
        if has_legacy_token {
            seen_tokens.insert(self.auth_token.as_str());
        }

        for (label, token) in &self.auth_tokens {
            if label.trim().is_empty() {
                return Err(ConfigError(
                    "auth_tokens labels must be non-empty".to_string(),
                ));
            }
            if has_legacy_token && label == DEFAULT_TOKEN_LABEL {
                return Err(ConfigError(format!(
                    "auth_tokens label '{DEFAULT_TOKEN_LABEL}' conflicts with auth_token; rename the label or unset auth_token"
                )));
            }
            if token.trim().is_empty() {
                return Err(ConfigError(format!(
                    "auth_tokens entry '{label}' must have a non-empty token"
                )));
            }
            if !seen_tokens.insert(token.as_str()) {
                return Err(ConfigError(format!(
                    "duplicate token value configured for auth_tokens entry '{label}'"
                )));
            }
        }

        if self.bind_addr.trim().is_empty() {
            return Err(ConfigError("bind_addr must not be empty".to_string()));
        }
        if self.log_dir.as_os_str().is_empty() {
            return Err(ConfigError("log_dir must not be empty".to_string()));
        }
        if self.queue_capacity == 0 {
            return Err(ConfigError(
                "queue_capacity must be greater than 0".to_string(),
            ));
        }
        if self.max_body_bytes == 0 {
            return Err(ConfigError(
                "max_body_bytes must be greater than 0".to_string(),
            ));
        }
        if self.prune_interval_secs == 0 {
            return Err(ConfigError(
                "prune_interval_secs must be greater than 0".to_string(),
            ));
        }

        let mut seen_slugs = HashSet::new();
        for (event_type, fields) in &self.csv_mirrors {
            let trimmed_type = event_type.trim();
            if trimmed_type.is_empty() {
                return Err(ConfigError(
                    "csv_mirrors event type keys must be non-empty".to_string(),
                ));
            }
            if trimmed_type.chars().count() > MAX_IDENTIFIER_LEN {
                return Err(ConfigError(format!(
                    "csv_mirrors event type '{trimmed_type}' exceeds maximum length of {MAX_IDENTIFIER_LEN} characters"
                )));
            }
            if self.csv_mirror_enabled && trimmed_type == TELEMETRY_EVENT_TYPE {
                return Err(ConfigError(format!(
                    "csv_mirrors entry '{TELEMETRY_EVENT_TYPE}' conflicts with csv_mirror_enabled = true; set csv_mirror_enabled = false to override it"
                )));
            }

            let slug = csv_mirror_slug(trimmed_type);
            if slug.is_empty() || slug.len() > MAX_CSV_MIRROR_SLUG_LEN {
                return Err(ConfigError(format!(
                    "csv_mirrors event type '{trimmed_type}' produces invalid filename slug '{slug}' (must be 1..={MAX_CSV_MIRROR_SLUG_LEN} chars of [a-z0-9-])"
                )));
            }
            if !seen_slugs.insert(slug.clone()) {
                return Err(ConfigError(format!(
                    "csv_mirrors event type '{trimmed_type}' collides on filename slug '{slug}'"
                )));
            }

            if fields.is_empty() {
                return Err(ConfigError(format!(
                    "csv_mirrors entry '{trimmed_type}' must specify at least one field"
                )));
            }

            let mut seen_fields = HashSet::new();
            for raw_field in fields {
                let field = raw_field.trim();
                if field.is_empty() {
                    return Err(ConfigError(format!(
                        "csv_mirrors entry '{trimmed_type}' contains an empty field name"
                    )));
                }
                if field == "timestamp" || field == "device" {
                    return Err(ConfigError(format!(
                        "csv_mirrors entry '{trimmed_type}' cannot include reserved field '{field}' (always prepended)"
                    )));
                }
                if field.contains([',', '"', '\n', '\r']) {
                    return Err(ConfigError(format!(
                        "csv_mirrors entry '{trimmed_type}' field '{field}' contains invalid CSV header characters"
                    )));
                }
                if !seen_fields.insert(field) {
                    return Err(ConfigError(format!(
                        "csv_mirrors entry '{trimmed_type}' contains duplicate field '{field}'"
                    )));
                }
            }
        }

        if self.sse.buffer_capacity == 0 {
            return Err(ConfigError(
                "sse.buffer_capacity must be greater than 0".to_string(),
            ));
        }
        if self.sse.max_subscribers == 0 {
            return Err(ConfigError(
                "sse.max_subscribers must be greater than 0".to_string(),
            ));
        }
        if self.sse.keepalive_secs == 0 {
            return Err(ConfigError(
                "sse.keepalive_secs must be greater than 0".to_string(),
            ));
        }

        if self.webhooks.queue_capacity == 0 {
            return Err(ConfigError(
                "webhooks.queue_capacity must be greater than 0".to_string(),
            ));
        }
        let mut seen_target_names = HashSet::new();
        for target in &self.webhooks.targets {
            let name = target.name.trim();
            if name.is_empty() {
                return Err(ConfigError(
                    "webhooks.targets[].name must be non-empty".to_string(),
                ));
            }
            if !seen_target_names.insert(name) {
                return Err(ConfigError(format!(
                    "duplicate webhook target name '{name}'"
                )));
            }
            let url = target.url.trim();
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(ConfigError(format!(
                    "webhook target '{name}' url must start with http:// or https://"
                )));
            }
            let host_part = url
                .split_once("://")
                .map(|(_, rest)| rest)
                .unwrap_or("")
                .split('/')
                .next()
                .unwrap_or("");
            if host_part.trim().is_empty() {
                return Err(ConfigError(format!(
                    "webhook target '{name}' url must include a host"
                )));
            }
            if target.timeout_secs == 0 {
                return Err(ConfigError(format!(
                    "webhook target '{name}' timeout_secs must be greater than 0"
                )));
            }
        }
        if self.webhooks.enabled && self.webhooks.targets.is_empty() {
            return Err(ConfigError(
                "webhooks.enabled = true requires at least one [[webhooks.targets]] entry"
                    .to_string(),
            ));
        }

        if self.mqtt.queue_capacity == 0 {
            return Err(ConfigError(
                "mqtt.queue_capacity must be greater than 0".to_string(),
            ));
        }
        if self.mqtt.qos > 1 {
            return Err(ConfigError("mqtt.qos must be 0 or 1".to_string()));
        }
        if self.mqtt.enabled {
            if self.mqtt.host.trim().is_empty() {
                return Err(ConfigError(
                    "mqtt.host is required when mqtt.enabled = true".to_string(),
                ));
            }
            if self.mqtt.port == 0 {
                return Err(ConfigError(
                    "mqtt.port must be greater than 0 when mqtt.enabled = true".to_string(),
                ));
            }
            if self.mqtt.client_id.trim().is_empty() {
                return Err(ConfigError(
                    "mqtt.client_id must be non-empty when mqtt.enabled = true".to_string(),
                ));
            }
            let prefix = self.mqtt.topic_prefix.trim();
            if prefix.is_empty() || prefix.contains(['+', '#']) {
                return Err(ConfigError(
                    "mqtt.topic_prefix must be non-empty and must not contain '+' or '#'"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Ensure `log_dir` exists and is writable by creating and removing a probe file.
    pub fn ensure_log_dir_writable(&self) -> Result<(), ConfigError> {
        fs::create_dir_all(&self.log_dir).map_err(|e| {
            ConfigError(format!(
                "failed to create log_dir '{}': {e}",
                self.log_dir.display()
            ))
        })?;

        let probe_path = self
            .log_dir
            .join(format!(".evelog-write-probe-{}", std::process::id()));
        fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&probe_path)
            .map_err(|e| {
                ConfigError(format!(
                    "log_dir '{}' is not writable: {e}",
                    self.log_dir.display()
                ))
            })?;
        let _ = fs::remove_file(&probe_path);
        Ok(())
    }
}

fn non_empty_opt(raw: &str) -> Option<String> {
    if raw.trim().is_empty() {
        None
    } else {
        Some(raw.to_string())
    }
}

/// Derive a filesystem-safe `[a-z0-9-]+` slug from an event type name.
///
/// Strips an optional leading `"telemetry."` prefix so `"telemetry.power"` maps to `"power"`
/// (`telemetry_power_YYYY-MM-DD.csv`).
pub fn csv_mirror_slug(event_type: &str) -> String {
    let lower = event_type.trim().to_ascii_lowercase();
    let stripped = lower.strip_prefix("telemetry.").unwrap_or(&lower);

    let mut slug = String::with_capacity(stripped.len());
    let mut last_was_dash = false;
    for ch in stripped.chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() {
            slug.push(ch);
            last_was_dash = false;
        } else if (ch == '.' || ch == '_' || ch == '-' || ch.is_ascii_whitespace())
            && !last_was_dash
            && !slug.is_empty()
        {
            slug.push('-');
            last_was_dash = true;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    slug
}

fn parse_env_auth_tokens(raw: &str) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut map = BTreeMap::new();
    if raw.trim().is_empty() {
        return Ok(map);
    }

    for entry in raw.split(',') {
        let Some((label_raw, token_raw)) = entry.split_once('=') else {
            return Err(ConfigError(
                "invalid EVELOG_AUTH_TOKENS entry: expected comma-separated 'label=token' pairs"
                    .to_string(),
            ));
        };
        let label = label_raw.trim();
        let token = token_raw.trim();
        if label.is_empty() || token.is_empty() {
            return Err(ConfigError(
                "invalid EVELOG_AUTH_TOKENS entry: label and token must be non-empty".to_string(),
            ));
        }
        if map.insert(label.to_string(), token.to_string()).is_some() {
            return Err(ConfigError(format!(
                "duplicate label '{label}' in EVELOG_AUTH_TOKENS"
            )));
        }
    }

    Ok(map)
}

fn parse_env_u64(key: &str, raw: &str) -> Result<u64, ConfigError> {
    raw.trim()
        .parse::<u64>()
        .map_err(|e| ConfigError(format!("invalid integer for {key}: '{raw}' ({e})")))
}

fn parse_env_usize(key: &str, raw: &str) -> Result<usize, ConfigError> {
    raw.trim()
        .parse::<usize>()
        .map_err(|e| ConfigError(format!("invalid integer for {key}: '{raw}' ({e})")))
}

fn parse_env_bool(key: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(ConfigError(format!(
            "invalid boolean for {key}: '{raw}' (expected true/false or 1/0)"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::tempdir;

    #[test]
    fn missing_token_fails() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(file, "bind_addr = \"127.0.0.1:9090\"").unwrap();

        let err = Config::load_with_env(&path, true, &HashMap::new()).unwrap_err();
        assert!(err.0.contains("auth token"), "unexpected error: {err}");
    }

    #[test]
    fn empty_token_fails() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(file, "auth_token = \"   \"").unwrap();

        let err = Config::load_with_env(&path, true, &HashMap::new()).unwrap_err();
        assert!(err.0.contains("auth_token"));
    }

    #[test]
    fn defaults_populate_correctly() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(file, "auth_token = \"secret-123\"").unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        assert_eq!(cfg.bind_addr, "0.0.0.0:8080");
        assert_eq!(cfg.log_dir, PathBuf::from("/home/dietpi/evelog/logs"));
        assert_eq!(cfg.auth_token, "secret-123");
        assert!(cfg.auth_tokens.is_empty());
        assert_eq!(cfg.retention_days, 35);
        assert_eq!(cfg.queue_capacity, 1024);
        assert_eq!(cfg.max_body_bytes, 65_536);
        assert!(cfg.csv_mirror_enabled);
        assert_eq!(cfg.prune_interval_secs, 3600);
    }

    #[test]
    fn auth_tokens_only_config_succeeds() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            r#"
[auth_tokens]
esp32-door-01 = "door-secret"
esp32-dht-01 = "dht-secret"
"#
        )
        .unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        assert!(cfg.auth_token.is_empty());
        assert_eq!(cfg.resolved_auth_tokens().len(), 2);
    }

    #[test]
    fn combined_auth_token_and_auth_tokens_succeeds() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            r#"
auth_token = "legacy-secret"

[auth_tokens]
cli = "cli-secret"
"#
        )
        .unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        let resolved = cfg.resolved_auth_tokens();
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0].label, "default");
        assert_eq!(resolved[1].label, "cli");
    }

    #[test]
    fn auth_tokens_empty_label_or_token_fails() {
        let cfg_empty_label = Config {
            auth_tokens: BTreeMap::from([("   ".to_string(), "tok".to_string())]),
            ..Config::default()
        };
        assert!(cfg_empty_label.validate().is_err());

        let cfg_empty_token = Config {
            auth_tokens: BTreeMap::from([("door".to_string(), "  ".to_string())]),
            ..Config::default()
        };
        assert!(cfg_empty_token.validate().is_err());
    }

    #[test]
    fn duplicate_auth_tokens_fail() {
        let dup_in_map = Config {
            auth_tokens: BTreeMap::from([
                ("client-a".to_string(), "same-secret".to_string()),
                ("client-b".to_string(), "same-secret".to_string()),
            ]),
            ..Config::default()
        };
        assert!(dup_in_map.validate().is_err());

        let dup_with_legacy = Config {
            auth_token: "shared-secret".to_string(),
            auth_tokens: BTreeMap::from([("client-a".to_string(), "shared-secret".to_string())]),
            ..Config::default()
        };
        assert!(dup_with_legacy.validate().is_err());
    }

    #[test]
    fn default_label_conflict_fails() {
        let cfg = Config {
            auth_token: "legacy-secret".to_string(),
            auth_tokens: BTreeMap::from([("default".to_string(), "other-secret".to_string())]),
            ..Config::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn env_overrides_toml() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            r#"
bind_addr = "127.0.0.1:8080"
log_dir = "/tmp/toml-logs"
auth_token = "toml-token"
retention_days = 10
queue_capacity = 128
max_body_bytes = 4096
csv_mirror_enabled = true
prune_interval_secs = 60
"#
        )
        .unwrap();

        let mut env = HashMap::new();
        env.insert("EVELOG_BIND_ADDR".to_string(), "0.0.0.0:9000".to_string());
        env.insert("EVELOG_LOG_DIR".to_string(), "/var/data/logs".to_string());
        env.insert("EVELOG_AUTH_TOKEN".to_string(), "env-token".to_string());
        env.insert("EVELOG_RETENTION_DAYS".to_string(), "45".to_string());
        env.insert("EVELOG_QUEUE_CAPACITY".to_string(), "2048".to_string());
        env.insert("EVELOG_MAX_BODY_BYTES".to_string(), "32768".to_string());
        env.insert("EVELOG_CSV_MIRROR".to_string(), "false".to_string());
        env.insert("EVELOG_PRUNE_INTERVAL_SECS".to_string(), "7200".to_string());

        let cfg = Config::load_with_env(&path, true, &env).unwrap();
        assert_eq!(cfg.bind_addr, "0.0.0.0:9000");
        assert_eq!(cfg.log_dir, PathBuf::from("/var/data/logs"));
        assert_eq!(cfg.auth_token, "env-token");
        assert_eq!(cfg.retention_days, 45);
        assert_eq!(cfg.queue_capacity, 2048);
        assert_eq!(cfg.max_body_bytes, 32_768);
        assert!(!cfg.csv_mirror_enabled);
        assert_eq!(cfg.prune_interval_secs, 7200);
    }

    #[test]
    fn env_auth_tokens_overrides_toml() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            r#"
[auth_tokens]
old-client = "old-secret"
"#
        )
        .unwrap();

        let mut env = HashMap::new();
        env.insert(
            "EVELOG_AUTH_TOKENS".to_string(),
            "esp32-a=tok=a, esp32-b=tok-b".to_string(),
        );

        let cfg = Config::load_with_env(&path, true, &env).unwrap();
        assert_eq!(cfg.auth_tokens.len(), 2);
        assert_eq!(cfg.auth_tokens.get("esp32-a").unwrap(), "tok=a");
        assert_eq!(cfg.auth_tokens.get("esp32-b").unwrap(), "tok-b");
        assert!(!cfg.auth_tokens.contains_key("old-client"));
    }

    #[test]
    fn invalid_env_auth_tokens_fails() {
        assert!(parse_env_auth_tokens("missing-equals").is_err());
        assert!(parse_env_auth_tokens("label=").is_err());
        assert!(parse_env_auth_tokens("=secret").is_err());
        assert!(parse_env_auth_tokens("a=1,a=2").is_err());
    }

    #[test]
    fn explicit_missing_file_fails() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("does-not-exist.toml");
        assert!(Config::load_with_env(&path, true, &HashMap::new()).is_err());
    }

    #[test]
    fn debug_redacts_auth_token_and_auth_tokens() {
        let cfg = Config {
            auth_token: "super-secret-value".to_string(),
            auth_tokens: BTreeMap::from([(
                "esp32-door-01".to_string(),
                "super-secret-door".to_string(),
            )]),
            ..Config::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-value"));
        assert!(!rendered.contains("super-secret-door"));
        assert!(rendered.contains("esp32-door-01"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn ensure_log_dir_creates_directory() {
        let dir = tempdir().unwrap();
        let nested = dir.path().join("nested/logs");
        let cfg = Config {
            log_dir: nested.clone(),
            auth_token: "token".to_string(),
            ..Config::default()
        };
        cfg.ensure_log_dir_writable().unwrap();
        assert!(nested.is_dir());
    }

    #[test]
    fn csv_mirror_slug_sanitizes_event_types() {
        assert_eq!(csv_mirror_slug("telemetry.power"), "power");
        assert_eq!(csv_mirror_slug("telemetry.soil_v2"), "soil-v2");
        assert_eq!(csv_mirror_slug("Battery.Status"), "battery-status");
        assert_eq!(csv_mirror_slug("telemetry..a__b-"), "a-b");
        assert_eq!(csv_mirror_slug("..."), "");
    }

    #[test]
    fn csv_mirrors_parse_and_resolve_from_toml() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(
            file,
            r#"
auth_token = "secret"

[csv_mirrors]
"telemetry.power" = ["voltage_v", "current_a"]
"battery.status" = ["pct", "charging"]
"#
        )
        .unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        let rules = cfg.resolved_csv_mirrors();
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0].event_type, "battery.status");
        assert_eq!(rules[0].file_prefix, "telemetry_battery-status");
        assert_eq!(rules[0].fields, vec!["pct", "charging"]);
        assert_eq!(rules[1].event_type, "telemetry.power");
        assert_eq!(rules[1].file_prefix, "telemetry_power");
        assert_eq!(rules[1].fields, vec!["voltage_v", "current_a"]);
    }

    #[test]
    fn csv_mirrors_rejects_telemetry_env_when_legacy_enabled() {
        let cfg = Config {
            auth_token: "secret".to_string(),
            csv_mirror_enabled: true,
            csv_mirrors: BTreeMap::from([(
                "telemetry.env".to_string(),
                vec!["temp_c".to_string()],
            )]),
            ..Config::default()
        };
        assert!(cfg.validate().is_err());

        // Allowed when legacy mirror is explicitly disabled.
        let cfg_override = Config {
            csv_mirror_enabled: false,
            ..cfg
        };
        assert!(cfg_override.validate().is_ok());
    }

    #[test]
    fn csv_mirrors_rejects_invalid_fields_and_collisions() {
        let empty_fields = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([("telemetry.power".to_string(), vec![])]),
            ..Config::default()
        };
        assert!(empty_fields.validate().is_err());

        let reserved_field = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([(
                "telemetry.power".to_string(),
                vec!["timestamp".to_string()],
            )]),
            ..Config::default()
        };
        assert!(reserved_field.validate().is_err());

        let dup_field = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([(
                "telemetry.power".to_string(),
                vec!["voltage_v".to_string(), "voltage_v".to_string()],
            )]),
            ..Config::default()
        };
        assert!(dup_field.validate().is_err());

        let bad_char_field = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([(
                "telemetry.power".to_string(),
                vec!["voltage,v".to_string()],
            )]),
            ..Config::default()
        };
        assert!(bad_char_field.validate().is_err());

        let slug_collision = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([
                ("telemetry.a.b".to_string(), vec!["x".to_string()]),
                ("telemetry.a_b".to_string(), vec!["y".to_string()]),
            ]),
            ..Config::default()
        };
        assert!(slug_collision.validate().is_err());

        let too_long_slug = Config {
            auth_token: "secret".to_string(),
            csv_mirrors: BTreeMap::from([(
                format!("telemetry.{}", "a".repeat(MAX_CSV_MIRROR_SLUG_LEN + 1)),
                vec!["x".to_string()],
            )]),
            ..Config::default()
        };
        assert!(too_long_slug.validate().is_err());
    }

    #[test]
    fn sse_defaults_off_and_validates_limits() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(file, "auth_token = \"secret\"").unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        assert!(!cfg.sse.enabled);
        assert_eq!(cfg.sse.buffer_capacity, DEFAULT_SSE_BUFFER_CAPACITY);
        assert_eq!(cfg.sse.max_subscribers, DEFAULT_SSE_MAX_SUBSCRIBERS);
        assert_eq!(cfg.sse.keepalive_secs, DEFAULT_SSE_KEEPALIVE_SECS);

        let mut env = HashMap::new();
        env.insert("EVELOG_SSE_ENABLED".to_string(), "true".to_string());
        let cfg_env = Config::load_with_env(&path, true, &env).unwrap();
        assert!(cfg_env.sse.enabled);

        let bad_buf = Config {
            auth_token: "secret".to_string(),
            sse: SseConfig {
                buffer_capacity: 0,
                ..SseConfig::default()
            },
            ..Config::default()
        };
        assert!(bad_buf.validate().is_err());

        let bad_subs = Config {
            auth_token: "secret".to_string(),
            sse: SseConfig {
                max_subscribers: 0,
                ..SseConfig::default()
            },
            ..Config::default()
        };
        assert!(bad_subs.validate().is_err());
    }

    #[test]
    fn webhooks_defaults_off_validates_and_redacts_secrets() {
        let cfg = Config {
            auth_token: "secret".to_string(),
            ..Config::default()
        };
        assert!(!cfg.webhooks.enabled);
        assert!(cfg.validate().is_ok());

        let enabled_empty = Config {
            auth_token: "secret".to_string(),
            webhooks: WebhooksConfig {
                enabled: true,
                targets: vec![],
                ..WebhooksConfig::default()
            },
            ..Config::default()
        };
        assert!(enabled_empty.validate().is_err());

        let valid_target = WebhookTargetConfig {
            name: "door-alerts".to_string(),
            url: "https://example.com/hook".to_string(),
            devices: vec![],
            types: vec!["door.open".to_string()],
            type_prefixes: vec![],
            min_severity: Severity::Warn,
            timeout_secs: 5,
            max_retries: 2,
            bearer_token: "secret-bearer".to_string(),
            hmac_secret: "secret-hmac".to_string(),
        };
        let debug_str = format!("{valid_target:?}");
        assert!(!debug_str.contains("secret-bearer"));
        assert!(!debug_str.contains("secret-hmac"));
        assert!(debug_str.contains("<redacted>"));

        let bad_url = Config {
            auth_token: "secret".to_string(),
            webhooks: WebhooksConfig {
                enabled: true,
                targets: vec![WebhookTargetConfig {
                    url: "ftp://bad.example/hook".to_string(),
                    ..valid_target.clone()
                }],
                ..WebhooksConfig::default()
            },
            ..Config::default()
        };
        assert!(bad_url.validate().is_err());

        let dup_name = Config {
            auth_token: "secret".to_string(),
            webhooks: WebhooksConfig {
                enabled: true,
                targets: vec![valid_target.clone(), valid_target],
                ..WebhooksConfig::default()
            },
            ..Config::default()
        };
        assert!(dup_name.validate().is_err());
    }

    #[test]
    fn mqtt_defaults_off_validates_env_and_redacts_password() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = fs::File::create(&path).unwrap();
        writeln!(file, "auth_token = \"secret\"").unwrap();

        let cfg = Config::load_with_env(&path, true, &HashMap::new()).unwrap();
        assert!(!cfg.mqtt.enabled);

        let mut env = HashMap::new();
        env.insert("EVELOG_MQTT_ENABLED".to_string(), "true".to_string());
        env.insert("EVELOG_MQTT_HOST".to_string(), "192.168.1.10".to_string());
        env.insert("EVELOG_MQTT_PORT".to_string(), "1884".to_string());
        env.insert("EVELOG_MQTT_USERNAME".to_string(), "evelog".to_string());
        env.insert(
            "EVELOG_MQTT_PASSWORD".to_string(),
            "super-secret-mqtt".to_string(),
        );
        let cfg_env = Config::load_with_env(&path, true, &env).unwrap();
        assert!(cfg_env.mqtt.enabled);
        assert_eq!(cfg_env.mqtt.host, "192.168.1.10");
        assert_eq!(cfg_env.mqtt.port, 1884);
        assert!(!format!("{cfg_env:?}").contains("super-secret-mqtt"));

        let missing_host = Config {
            auth_token: "secret".to_string(),
            mqtt: MqttConfig {
                enabled: true,
                ..MqttConfig::default()
            },
            ..Config::default()
        };
        assert!(missing_host.validate().is_err());

        let bad_qos = Config {
            auth_token: "secret".to_string(),
            mqtt: MqttConfig {
                enabled: true,
                host: "127.0.0.1".to_string(),
                qos: 2,
                ..MqttConfig::default()
            },
            ..Config::default()
        };
        assert!(bad_qos.validate().is_err());

        let bad_prefix = Config {
            auth_token: "secret".to_string(),
            mqtt: MqttConfig {
                enabled: true,
                host: "127.0.0.1".to_string(),
                topic_prefix: "evelog/#".to_string(),
                ..MqttConfig::default()
            },
            ..Config::default()
        };
        assert!(bad_prefix.validate().is_err());
    }
}
