use crate::model::{default_true, PointConfig};
use crate::topic::{telemetry_topic, validate_publish_topic};
use anyhow::{Context, Result};
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

const CONFIG_FILE_NAME: &str = "config.toml";
pub const CURRENT_CONFIG_VERSION: u32 = 3;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppConfig {
    pub version: u32,
    pub bacnet: BacnetConfig,
    pub mqtt: MqttConfig,
    #[serde(default)]
    pub points: Vec<PointConfig>,
    pub ui: UiPreferences,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BacnetConfig {
    #[serde(default)]
    pub selected_interface: Option<Ipv4Addr>,
    #[serde(default = "default_true")]
    pub discover_all_interfaces: bool,
    #[serde(default = "default_bacnet_port")]
    pub port: u16,
    #[serde(default = "default_broadcast_address")]
    pub broadcast_address: Ipv4Addr,
    #[serde(default = "default_discovery_window_ms")]
    pub discovery_window_ms: u64,
    #[serde(default = "default_apdu_timeout_ms")]
    pub apdu_timeout_ms: u64,
    /// How many devices the republisher reads concurrently per poll cycle.
    #[serde(default = "default_poll_concurrency")]
    pub poll_concurrency: usize,
    /// Cap on the exponential retry delay for devices whose reads keep failing.
    #[serde(default = "default_device_backoff_max_secs")]
    pub device_backoff_max_secs: u64,
    #[serde(default = "default_discovery_bind_failure_policy")]
    pub discovery_bind_failure_policy: DiscoveryBindFailurePolicy,
    #[serde(default)]
    pub bbmd: Option<BbmdConfig>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryBindFailurePolicy {
    /// Skip interfaces that cannot bind and continue on the remaining NICs.
    Skip,
    /// Abort discovery when any selected interface cannot bind.
    Strict,
}

impl std::fmt::Display for DiscoveryBindFailurePolicy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Skip => formatter.write_str("Skip failed interfaces"),
            Self::Strict => formatter.write_str("Fail on bind error"),
        }
    }
}

impl DiscoveryBindFailurePolicy {
    pub const ALL: [Self; 2] = [Self::Skip, Self::Strict];
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BbmdConfig {
    pub address: Ipv4Addr,
    #[serde(default = "default_bacnet_port")]
    pub port: u16,
    #[serde(default = "default_foreign_device_ttl_secs")]
    pub ttl_secs: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MqttConfig {
    #[serde(default = "default_mqtt_host")]
    pub host: String,
    #[serde(default = "default_mqtt_port")]
    pub port: u16,
    #[serde(default = "default_true")]
    pub use_tls: bool,
    #[serde(default = "default_client_id")]
    pub client_id: String,
    #[serde(default = "default_topic_prefix")]
    pub topic_prefix: String,
    #[serde(default = "default_health_topic")]
    pub health_topic: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub ca_cert_path: Option<String>,
    #[serde(default)]
    pub client_cert_path: Option<String>,
    #[serde(default)]
    pub client_key_path: Option<String>,
    #[serde(default)]
    pub client_key_passphrase: Option<String>,
    #[serde(default)]
    pub remember_secrets: bool,
    #[serde(default)]
    pub retain: bool,
    #[serde(default = "default_keep_alive_secs")]
    pub keep_alive_secs: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UiTheme {
    Auto,
    Light,
    Dark,
}

impl std::fmt::Display for UiTheme {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => formatter.write_str("Auto"),
            Self::Light => formatter.write_str("Light"),
            Self::Dark => formatter.write_str("Dark"),
        }
    }
}

impl UiTheme {
    pub const ALL: [Self; 3] = [Self::Auto, Self::Light, Self::Dark];
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UiPreferences {
    #[serde(default = "default_ui_theme")]
    pub theme: UiTheme,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            version: CURRENT_CONFIG_VERSION,
            bacnet: BacnetConfig::default(),
            mqtt: MqttConfig::default(),
            points: Vec::new(),
            ui: UiPreferences::default(),
        }
    }
}

impl AppConfig {
    /// Stamps the config with the current version and applies one-time upgrades from older saves.
    pub fn migrate(&mut self) {
        if self.version < 3 && self.bacnet.port == default_bacnet_device_port() {
            // Ephemeral port avoids UDP/47808 conflicts with another local BACnet stack.
            self.bacnet.port = 0;
        }
        self.version = CURRENT_CONFIG_VERSION;
    }

    pub fn sanitized_for_save(&self) -> Self {
        let mut clone = self.clone();
        if !clone.mqtt.remember_secrets {
            clone.mqtt.password = None;
            clone.mqtt.client_key_passphrase = None;
        }
        clone
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.bacnet.discovery_window_ms < 250 {
            return Err("BACnet discovery window must be at least 250 ms".to_string());
        }
        if self.bacnet.apdu_timeout_ms < 250 {
            return Err("BACnet APDU timeout must be at least 250 ms".to_string());
        }
        if self.bacnet.poll_concurrency == 0 || self.bacnet.poll_concurrency > 64 {
            return Err("BACnet poll concurrency must be between 1 and 64".to_string());
        }
        if self.bacnet.device_backoff_max_secs < 10 {
            return Err("Device backoff cap must be at least 10 seconds".to_string());
        }
        if self.mqtt.host.trim().is_empty() {
            return Err("MQTT host cannot be empty".to_string());
        }
        if self.mqtt.port == 0 {
            return Err("MQTT port cannot be 0".to_string());
        }
        if self.mqtt.topic_prefix.trim().is_empty() {
            return Err("MQTT topic prefix cannot be empty".to_string());
        }
        validate_publish_topic(&self.mqtt.health_topic)
            .map_err(|error| format!("MQTT health topic is invalid: {error}"))?;
        if path_is_empty(&self.mqtt.ca_cert_path) {
            return Err("MQTT CA certificate path cannot be blank".to_string());
        }
        if path_is_empty(&self.mqtt.client_cert_path) {
            return Err("MQTT client certificate path cannot be blank".to_string());
        }
        if path_is_empty(&self.mqtt.client_key_path) {
            return Err("MQTT client key path cannot be blank".to_string());
        }
        let cert_set = self
            .mqtt
            .client_cert_path
            .as_ref()
            .is_some_and(|v| !v.trim().is_empty());
        let key_set = self
            .mqtt
            .client_key_path
            .as_ref()
            .is_some_and(|v| !v.trim().is_empty());
        if cert_set != key_set {
            return Err(
                "MQTT client certificate and client key paths must be configured together"
                    .to_string(),
            );
        }
        for point in &self.points {
            if point.enabled && point.device_instance == 0 {
                return Err(format!(
                    "{} has no BACnet device instance",
                    point.display_name()
                ));
            }
            if point.enabled && point.poll_interval_secs == 0 {
                return Err(format!(
                    "{} poll interval cannot be 0",
                    point.display_name()
                ));
            }
            if point.enabled {
                validate_publish_topic(&telemetry_topic(&self.mqtt, point)).map_err(|error| {
                    format!("{} MQTT topic is invalid: {error}", point.display_name())
                })?;
            }
        }
        Ok(())
    }
}

impl Default for BacnetConfig {
    fn default() -> Self {
        Self {
            selected_interface: None,
            discover_all_interfaces: false,
            port: default_bacnet_port(),
            broadcast_address: default_broadcast_address(),
            discovery_window_ms: default_discovery_window_ms(),
            apdu_timeout_ms: default_apdu_timeout_ms(),
            poll_concurrency: default_poll_concurrency(),
            device_backoff_max_secs: default_device_backoff_max_secs(),
            discovery_bind_failure_policy: default_discovery_bind_failure_policy(),
            bbmd: None,
        }
    }
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            host: default_mqtt_host(),
            port: default_mqtt_port(),
            use_tls: true,
            client_id: default_client_id(),
            topic_prefix: default_topic_prefix(),
            health_topic: default_health_topic(),
            username: None,
            password: None,
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
            client_key_passphrase: None,
            remember_secrets: false,
            retain: false,
            keep_alive_secs: default_keep_alive_secs(),
        }
    }
}

impl Default for UiPreferences {
    fn default() -> Self {
        Self {
            theme: default_ui_theme(),
        }
    }
}

pub fn config_path() -> Result<PathBuf> {
    let project_dirs = ProjectDirs::from("com", "netix", "bacnet-republisher")
        .context("failed to resolve OS config directory")?;
    Ok(project_dirs.config_dir().join(CONFIG_FILE_NAME))
}

pub fn load_or_default() -> (AppConfig, PathBuf, String) {
    let path = match config_path() {
        Ok(path) => path,
        Err(error) => {
            return (
                AppConfig::default(),
                PathBuf::from(CONFIG_FILE_NAME),
                error.to_string(),
            )
        }
    };

    match load_from_path(&path) {
        Ok(config) => (config, path, "Loaded saved configuration".to_string()),
        Err(error) if path.exists() => (
            AppConfig::default(),
            path,
            format!("Using defaults; config load failed: {error:#}"),
        ),
        Err(_) => (
            AppConfig::default(),
            path,
            "Using default configuration".to_string(),
        ),
    }
}

pub fn load_from_path(path: &Path) -> Result<AppConfig> {
    let raw =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let mut config: AppConfig =
        toml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))?;
    config.migrate();
    Ok(config)
}

pub fn save_to_path(path: &Path, config: &AppConfig) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let raw =
        toml::to_string_pretty(&config.sanitized_for_save()).context("failed to encode config")?;
    fs::write(path, raw).with_context(|| format!("failed to write {}", path.display()))
}

/// `0` lets the OS assign an ephemeral port so I-Am responses aren't stolen by another listener on 47808.
fn default_bacnet_port() -> u16 {
    0
}

fn default_bacnet_device_port() -> u16 {
    0xBAC0
}

fn default_broadcast_address() -> Ipv4Addr {
    Ipv4Addr::BROADCAST
}

fn default_discovery_window_ms() -> u64 {
    3_000
}

fn default_apdu_timeout_ms() -> u64 {
    2_000
}

fn default_poll_concurrency() -> usize {
    8
}

fn default_device_backoff_max_secs() -> u64 {
    300
}

fn default_discovery_bind_failure_policy() -> DiscoveryBindFailurePolicy {
    DiscoveryBindFailurePolicy::Skip
}

fn default_foreign_device_ttl_secs() -> u16 {
    300
}

fn default_mqtt_host() -> String {
    "localhost".to_string()
}

fn default_mqtt_port() -> u16 {
    8883
}

fn default_client_id() -> String {
    "netix-bacnet-republisher".to_string()
}

fn default_topic_prefix() -> String {
    "Netix/Site".to_string()
}

fn default_health_topic() -> String {
    "Netix/Site/_health/bacnet-republisher".to_string()
}

fn default_keep_alive_secs() -> u64 {
    30
}

fn default_ui_theme() -> UiTheme {
    UiTheme::Auto
}

fn path_is_empty(value: &Option<String>) -> bool {
    value.as_ref().is_some_and(|path| path.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_for_save_respects_remember_secrets() {
        let mut config = AppConfig::default();
        config.mqtt.username = Some("user".into());
        config.mqtt.password = Some("secret".into());
        config.mqtt.client_key_passphrase = Some("key-secret".into());

        let stripped = config.sanitized_for_save();
        assert_eq!(stripped.mqtt.username.as_deref(), Some("user"));
        assert_eq!(stripped.mqtt.password, None);
        assert_eq!(stripped.mqtt.client_key_passphrase, None);

        config.mqtt.remember_secrets = true;
        let kept = config.sanitized_for_save();
        assert_eq!(kept.mqtt.password.as_deref(), Some("secret"));
        assert_eq!(
            kept.mqtt.client_key_passphrase.as_deref(),
            Some("key-secret")
        );
    }

    #[test]
    fn config_round_trips_toml_and_reports_read_or_parse_errors() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("nested/config.toml");
        let mut config = AppConfig::default();
        config.points.push(PointConfig {
            device_instance: 1234,
            object_instance: 1,
            tag_path: "AHU1/SupplyTemp".into(),
            ..PointConfig::default()
        });

        save_to_path(&path, &config).unwrap();
        let loaded = load_from_path(&path).unwrap();
        assert_eq!(loaded.points.len(), 1);
        assert_eq!(loaded.points[0].tag_path, "AHU1/SupplyTemp");

        assert!(load_from_path(&temp.path().join("missing.toml")).is_err());
        let bad = temp.path().join("bad.toml");
        fs::write(&bad, "not = [valid").unwrap();
        assert!(load_from_path(&bad).is_err());
    }

    #[test]
    fn migrates_version_one_port_without_overwriting_custom_or_v3_ports() {
        let raw = r#"
version = 1
[bacnet]
port = 47808
[mqtt]
host = "broker.example.com"
[ui]
theme = "auto"
"#;
        let mut v1: AppConfig = toml::from_str(raw).unwrap();
        v1.migrate();
        assert_eq!(v1.version, CURRENT_CONFIG_VERSION);
        assert_eq!(v1.bacnet.port, 0);
        assert_eq!(v1.mqtt.ca_cert_path, None);

        // Explicit v3 port 47808 and custom v1 ports are preserved.
        let mut v3 = AppConfig::default();
        v3.bacnet.port = 47808;
        v3.migrate();
        assert_eq!(v3.bacnet.port, 47808);
    }

    #[test]
    fn validation_checks_bacnet_mqtt_tls_and_point_constraints() {
        assert_eq!(AppConfig::default().validate(), Ok(()));
        let expect_err = |mutate: fn(&mut AppConfig), needle: &str| {
            let mut c = AppConfig::default();
            mutate(&mut c);
            let err = c.validate().expect_err(needle);
            assert!(err.contains(needle), "expected '{needle}' in '{err}'");
        };
        expect_err(|c| c.bacnet.discovery_window_ms = 249, "discovery window");
        expect_err(|c| c.bacnet.apdu_timeout_ms = 249, "APDU timeout");
        expect_err(|c| c.bacnet.poll_concurrency = 0, "poll concurrency");
        expect_err(|c| c.bacnet.poll_concurrency = 65, "poll concurrency");
        expect_err(|c| c.bacnet.device_backoff_max_secs = 9, "backoff cap");
        expect_err(|c| c.mqtt.host = "  ".into(), "MQTT host");
        expect_err(|c| c.mqtt.port = 0, "MQTT port");
        expect_err(|c| c.mqtt.topic_prefix = " ".into(), "topic prefix");
        expect_err(|c| c.mqtt.health_topic = "Netix/#".into(), "health topic");
        expect_err(|c| c.mqtt.ca_cert_path = Some(" ".into()), "CA certificate");
        expect_err(|c| c.mqtt.client_cert_path = Some("".into()), "client cert");
        expect_err(|c| c.mqtt.client_key_path = Some(" ".into()), "client key");
        expect_err(|c| c.mqtt.client_cert_path = Some("/c".into()), "together");
        expect_err(|c| c.mqtt.client_key_path = Some("/k".into()), "together");
        expect_err(|c| c.points.push(PointConfig::default()), "no BACnet");
        expect_err(
            |c| {
                let mut p = PointConfig::default();
                (p.device_instance, p.poll_interval_secs) = (100, 0);
                c.points.push(p);
            },
            "poll interval",
        );

        let mut ok = AppConfig::default();
        ok.mqtt.client_cert_path = Some("/c.pem".into());
        ok.mqtt.client_key_path = Some("/k.pem".into());
        let mut disabled = PointConfig::default();
        (disabled.enabled, disabled.poll_interval_secs) = (false, 0);
        ok.points.push(disabled);
        assert_eq!(ok.validate(), Ok(()));
    }
}
