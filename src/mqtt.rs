use crate::config::MqttConfig;
use crate::model::{PointSample, PublishStats};
use anyhow::{anyhow, Context, Result};
use rumqttc::tokio_rustls::rustls::pki_types::{
    pem::{self, PemObject},
    CertificateDer, PrivateKeyDer,
};
use rumqttc::{
    AsyncClient, Event, MqttOptions, Packet, PublishOptions, QoS, TlsConfiguration, Transport,
};
use serde_json::json;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;

const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
// Bounds queued QoS 1 publishes; full channel fails fast, never blocks polling.
const OUTBOUND_CHANNEL_CAPACITY: usize = 4096;

pub trait MqttPublisher {
    fn publish<'a>(
        &'a mut self,
        topic: &'a str,
        payload: Vec<u8>,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectBackoff {
    current: Duration,
    max: Duration,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self {
            current: BACKOFF_INITIAL,
            max: BACKOFF_MAX,
        }
    }
}

impl ReconnectBackoff {
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current;
        self.current = self.current.saturating_mul(2).min(self.max);
        delay
    }

    pub fn reset(&mut self) {
        self.current = BACKOFF_INITIAL;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthSnapshot {
    pub published: usize,
    pub failed_reads: usize,
    pub failed_publishes: usize,
    pub stale_points: usize,
    pub reconnects: usize,
    pub last_error: Option<String>,
}

impl HealthSnapshot {
    pub fn status(&self) -> &'static str {
        if self.failed_reads == 0 && self.failed_publishes == 0 && self.stale_points == 0 {
            "ok"
        } else {
            "degraded"
        }
    }
}

#[derive(Default)]
struct ConnectionState {
    connected: AtomicBool,
    reconnects: AtomicUsize,
    last_error: Mutex<Option<String>>,
}

impl ConnectionState {
    fn record_connack(&self) {
        self.connected.store(true, Ordering::Relaxed);
        if let Ok(mut last_error) = self.last_error.lock() {
            *last_error = None;
        }
    }

    fn record_error(&self, error: impl Into<String>) {
        if self.connected.swap(false, Ordering::Relaxed) {
            self.reconnects.fetch_add(1, Ordering::Relaxed);
        }
        if let Ok(mut last_error) = self.last_error.lock() {
            *last_error = Some(error.into());
        }
    }
}

pub struct RumqttPublisher {
    client: AsyncClient,
    state: Arc<ConnectionState>,
    eventloop_task: tokio::task::JoinHandle<()>,
}

impl RumqttPublisher {
    /// Must be called from within a tokio runtime: the event loop runs in a spawned task.
    pub fn new(config: &MqttConfig) -> Result<Self> {
        let mut options = MqttOptions::new(&config.client_id, (config.host.as_str(), config.port));
        options.set_keep_alive(
            u16::try_from(config.keep_alive_secs.max(5))
                .context("MQTT keep-alive exceeds the 65535-second protocol limit")?,
        );
        options.set_transport(build_transport(config)?);
        if let Some(username) = config.username.as_deref().filter(|value| !value.is_empty()) {
            options.set_credentials(username, config.password.clone().unwrap_or_default());
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            anyhow!("RumqttPublisher::new must be called from within a tokio runtime")
        })?;
        let (client, mut eventloop) = AsyncClient::builder(options)
            .capacity(OUTBOUND_CHANNEL_CAPACITY)
            .build();
        let state = Arc::new(ConnectionState::default());

        // Event loop runs in its own task; driving it from publish() would deadlock.
        let eventloop_task = runtime.spawn({
            let state = Arc::clone(&state);
            async move {
                let mut backoff = ReconnectBackoff::default();
                loop {
                    match eventloop.poll().await {
                        Ok(Event::Incoming(Packet::ConnAck(_))) => {
                            state.record_connack();
                            backoff.reset();
                        }
                        Ok(_) => {}
                        Err(error) => {
                            state.record_error(error.to_string());
                            sleep(backoff.next_delay()).await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            client,
            state,
            eventloop_task,
        })
    }

    /// Hands a publish to the event loop without blocking; fails fast if the outbound channel is full.
    fn enqueue(&self, topic: &str, payload: Vec<u8>, retain: bool) -> Result<()> {
        self.client
            .try_publish(
                topic,
                payload,
                PublishOptions::new(QoS::AtLeastOnce).retain(retain),
            )
            .map_err(|error| anyhow!("failed to enqueue MQTT publish to {topic}: {error}"))
    }

    pub fn enqueue_samples(
        &mut self,
        config: &MqttConfig,
        samples: &[PointSample],
    ) -> PublishStats {
        let mut stats = PublishStats::empty();
        for sample in samples {
            stats.queued += 1;
            let payload = match serde_json::to_vec(&sample.value.as_json_value()) {
                Ok(payload) => payload,
                Err(error) => {
                    stats.record_failure(error.to_string());
                    continue;
                }
            };
            match self.enqueue(&sample.topic, payload, config.retain) {
                Ok(()) => stats.published += 1,
                Err(error) => stats.record_failure(error.to_string()),
            }
        }

        stats.reconnects = self.state.reconnects.load(Ordering::Relaxed);
        if stats.last_error.is_none() {
            if let Ok(last_error) = self.state.last_error.lock() {
                stats.last_error = last_error.clone();
            }
        }
        stats
    }
}

impl Drop for RumqttPublisher {
    fn drop(&mut self) {
        self.client.try_disconnect().ok();
        self.eventloop_task.abort();
    }
}

impl MqttPublisher for RumqttPublisher {
    fn publish<'a>(
        &'a mut self,
        topic: &'a str,
        payload: Vec<u8>,
        retain: bool,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { self.enqueue(topic, payload, retain) })
    }
}

pub async fn publish_samples<P: MqttPublisher + Send>(
    publisher: &mut P,
    config: &MqttConfig,
    samples: &[PointSample],
) -> PublishStats {
    let mut stats = PublishStats::empty();

    for sample in samples {
        stats.queued += 1;
        let payload = match serde_json::to_vec(&sample.value.as_json_value()) {
            Ok(payload) => payload,
            Err(error) => {
                stats.record_failure(error.to_string());
                continue;
            }
        };

        match publisher
            .publish(&sample.topic, payload, config.retain)
            .await
        {
            Ok(()) => stats.published += 1,
            Err(error) => stats.record_failure(error.to_string()),
        }
    }

    stats
}

pub async fn publish_health<P: MqttPublisher + Send>(
    publisher: &mut P,
    config: &MqttConfig,
    snapshot: HealthSnapshot,
) -> Result<()> {
    let payload = json!({
        "status": snapshot.status(),
        "published": snapshot.published,
        "failed_reads": snapshot.failed_reads,
        "failed_publishes": snapshot.failed_publishes,
        "stale_points": snapshot.stale_points,
        "reconnects": snapshot.reconnects,
        "last_error": snapshot.last_error,
        "timestamp": crate::model::now_millis(),
    });
    publisher
        .publish(
            &config.health_topic,
            serde_json::to_vec(&payload).context("failed to encode health payload")?,
            true,
        )
        .await
}

fn build_transport(config: &MqttConfig) -> Result<Transport> {
    if !config.use_tls {
        return Ok(Transport::tcp());
    }

    let client_auth = match (&config.client_cert_path, &config.client_key_path) {
        (Some(cert_path), Some(key_path)) => Some((
            load_cert_chain(Path::new(cert_path))
                .with_context(|| format!("failed to load MQTT client certificate {cert_path}"))?,
            load_private_key(Path::new(key_path))
                .with_context(|| format!("failed to load MQTT client key {key_path}"))?,
        )),
        _ => None,
    };

    if client_auth.is_none() && config.ca_cert_path.is_none() {
        return Ok(Transport::tls_with_default_config());
    }

    let roots = if let Some(ca_path) = &config.ca_cert_path {
        load_root_store_from_file(Path::new(ca_path))
            .with_context(|| format!("failed to load MQTT CA certificate {ca_path}"))?
    } else {
        load_native_root_store().context("failed to load platform TLS root certificates")?
    };

    let builder =
        rumqttc::tokio_rustls::rustls::ClientConfig::builder().with_root_certificates(roots);
    let tls_config = if let Some((certs, key)) = client_auth {
        builder
            .with_client_auth_cert(certs, key)
            .context("failed to configure MQTT client certificate")?
    } else {
        builder.with_no_client_auth()
    };

    Ok(Transport::tls_with_config(TlsConfiguration::Rustls(
        Arc::new(tls_config),
    )))
}

fn load_root_store_from_file(path: &Path) -> Result<rumqttc::tokio_rustls::rustls::RootCertStore> {
    let mut roots = rumqttc::tokio_rustls::rustls::RootCertStore::empty();
    let certs = load_cert_chain(path)?;
    let (added, ignored) = roots.add_parsable_certificates(certs);
    if added == 0 {
        return Err(anyhow!(
            "no usable CA certificates found; ignored {ignored}"
        ));
    }
    Ok(roots)
}

fn load_native_root_store() -> Result<rumqttc::tokio_rustls::rustls::RootCertStore> {
    let mut roots = rumqttc::tokio_rustls::rustls::RootCertStore::empty();
    let result = rustls_native_certs::load_native_certs();
    for cert in result.certs {
        roots
            .add(cert)
            .context("failed to add native TLS root certificate")?;
    }
    if roots.is_empty() {
        return Err(anyhow!(
            "no native TLS root certificates loaded: {:?}",
            result.errors
        ));
    }
    Ok(roots)
}

fn load_cert_chain(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let raw = fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    CertificateDer::pem_reader_iter(raw.as_slice())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(pem_error)
        .with_context(|| format!("failed to parse certificates from {}", path.display()))
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let raw = fs::read(path).with_context(|| format!("failed to read {}", path.display()))?;
    PrivateKeyDer::pem_reader_iter(raw.as_slice())
        .next()
        .transpose()
        .map_err(pem_error)
        .with_context(|| format!("failed to parse private key from {}", path.display()))?
        .ok_or_else(|| anyhow!("no private key found in {}", path.display()))
}

// pem::Error prints labels as byte arrays; keep them readable in the log.
fn pem_error(error: pem::Error) -> anyhow::Error {
    match error {
        pem::Error::MissingSectionEnd { end_marker } => anyhow!(
            "section end {:?} missing",
            String::from_utf8_lossy(&end_marker)
        ),
        pem::Error::IllegalSectionStart { line } => anyhow!(
            "illegal section start: {:?}",
            String::from_utf8_lossy(&line)
        ),
        pem::Error::Base64Decode(message) => anyhow!(message),
        other => anyhow!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{PointConfig, TelemetryValue};

    #[derive(Default)]
    struct FakePublisher {
        calls: Vec<(String, Vec<u8>, bool)>,
        fail: bool,
    }

    impl MqttPublisher for FakePublisher {
        fn publish<'a>(
            &'a mut self,
            topic: &'a str,
            payload: Vec<u8>,
            retain: bool,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            Box::pin(async move {
                if self.fail {
                    anyhow::bail!("publish failed");
                }
                self.calls.push((topic.to_string(), payload, retain));
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn publishes_json_scalars_and_tracks_failures() {
        let mut publisher = FakePublisher::default();
        let config = MqttConfig {
            retain: true,
            ..Default::default()
        };
        let sample = PointSample {
            point: PointConfig::default(),
            value: TelemetryValue::Number(22.5),
            topic: "Netix/Site/AHU1/Temp".into(),
            timestamp_ms: 1,
        };

        let ok = publish_samples(&mut publisher, &config, std::slice::from_ref(&sample)).await;
        assert_eq!((ok.queued, ok.published, ok.failed), (1, 1, 0));
        assert_eq!(publisher.calls[0].0, "Netix/Site/AHU1/Temp");
        assert_eq!(
            (publisher.calls[0].1.as_slice(), publisher.calls[0].2),
            (&b"22.5"[..], true)
        );

        let mut failing = FakePublisher {
            calls: Vec::new(),
            fail: true,
        };
        let err = publish_samples(&mut failing, &MqttConfig::default(), &[sample]).await;
        assert_eq!((err.queued, err.published, err.failed), (1, 0, 1));
        assert!(err
            .last_error
            .as_deref()
            .unwrap()
            .contains("publish failed"));
    }

    #[tokio::test]
    async fn health_payload_reports_ok_and_degraded_states() {
        let mut publisher = FakePublisher::default();
        let cfg = MqttConfig::default();
        let mut snap = HealthSnapshot {
            published: 3,
            failed_reads: 0,
            failed_publishes: 0,
            stale_points: 0,
            reconnects: 0,
            last_error: None,
        };
        publish_health(&mut publisher, &cfg, snap.clone())
            .await
            .unwrap();
        let ok: serde_json::Value = serde_json::from_slice(&publisher.calls[0].1).unwrap();
        assert_eq!(ok["status"], "ok");

        (snap.published, snap.failed_reads, snap.failed_publishes) = (1, 2, 3);
        (snap.stale_points, snap.reconnects, snap.last_error) = (4, 5, Some("network".into()));
        publish_health(&mut publisher, &cfg, snap).await.unwrap();
        let deg: serde_json::Value = serde_json::from_slice(&publisher.calls[1].1).unwrap();
        assert_eq!(deg["status"], "degraded");
        assert_eq!(
            (
                deg["published"].as_u64(),
                deg["stale_points"].as_u64(),
                deg["reconnects"].as_u64()
            ),
            (Some(1), Some(4), Some(5))
        );
    }

    #[test]
    fn backoff_and_connection_state_transitions() {
        let mut backoff = ReconnectBackoff::default();
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
        assert_eq!(backoff.next_delay(), Duration::from_secs(2));
        for _ in 0..10 {
            backoff.next_delay();
        }
        assert_eq!(backoff.next_delay(), Duration::from_secs(30));
        backoff.reset();
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));

        let state = ConnectionState::default();
        state.record_error("initial failure");
        assert_eq!(state.reconnects.load(Ordering::Relaxed), 0);
        assert_eq!(
            state.last_error.lock().unwrap().as_deref(),
            Some("initial failure")
        );

        state.record_connack();
        assert!(state.connected.load(Ordering::Relaxed));
        assert_eq!(*state.last_error.lock().unwrap(), None);

        state.record_error("network closed");
        assert!(!state.connected.load(Ordering::Relaxed));
        assert_eq!(state.reconnects.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn transport_and_publisher_setup_validate_tls_and_runtime() {
        let mut tcp = MqttConfig::default();
        assert!(build_transport(&tcp).is_ok());
        tcp.use_tls = false;
        assert!(build_transport(&tcp).is_ok());

        let temp = tempfile::tempdir().unwrap();
        let empty = temp.path().join("empty.pem");
        fs::write(&empty, b"not a pem").unwrap();
        let empty_str = empty.to_string_lossy().into_owned();

        let mut bad = MqttConfig {
            ca_cert_path: Some(empty_str.clone()),
            ..Default::default()
        };
        assert!(build_transport(&bad).is_err());

        bad.ca_cert_path = None;
        bad.client_cert_path = Some(empty_str.clone());
        bad.client_key_path = Some(empty_str);
        assert!(build_transport(&bad).is_err());

        assert!(RumqttPublisher::new(&tcp).is_err());
        tcp.keep_alive_secs = u64::from(u16::MAX) + 1;
        assert!(RumqttPublisher::new(&tcp).is_err());
    }

    fn pem_section(label: &str, body: &str) -> String {
        format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n")
    }

    #[test]
    fn loads_every_certificate_and_the_first_key_of_each_kind() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("bundle.pem");
        for (label, body) in [
            ("RSA PRIVATE KEY", "AQ=="),
            ("PRIVATE KEY", "Ag=="),
            ("EC PRIVATE KEY", "Aw=="),
        ] {
            let bundle = [
                pem_section("CERTIFICATE", "AAEC"),
                pem_section("UNKNOWN", "AAAA"),
                pem_section(label, body),
                pem_section("PRIVATE KEY", "/w=="),
                pem_section("CERTIFICATE", "AwQF"),
            ]
            .concat();
            for text in [bundle.replace('\n', "\r\n"), bundle] {
                fs::write(&path, text).unwrap();
                let certs = load_cert_chain(&path).unwrap();
                assert_eq!(certs.len(), 2);
                assert_eq!(certs[0].as_ref(), [0, 1, 2]);
                assert_eq!(certs[1].as_ref(), [3, 4, 5]);
                match (label, load_private_key(&path).unwrap()) {
                    ("RSA PRIVATE KEY", PrivateKeyDer::Pkcs1(key)) => {
                        assert_eq!(key.secret_pkcs1_der(), [1])
                    }
                    ("PRIVATE KEY", PrivateKeyDer::Pkcs8(key)) => {
                        assert_eq!(key.secret_pkcs8_der(), [2])
                    }
                    ("EC PRIVATE KEY", PrivateKeyDer::Sec1(key)) => {
                        assert_eq!(key.secret_sec1_der(), [3])
                    }
                    (label, _) => panic!("wrong key kind for {label}"),
                }
            }
        }
    }

    #[test]
    fn pem_errors_stay_readable() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("bad.pem");
        let shown = path.display();

        fs::write(&path, pem_section("CERTIFICATE", "AAEC")).unwrap();
        assert_eq!(
            format!("{:#}", load_private_key(&path).unwrap_err()),
            format!("no private key found in {shown}")
        );
        fs::write(&path, "not a pem").unwrap();
        assert!(load_cert_chain(&path).unwrap().is_empty());

        for (text, reason) in [
            (
                "-----BEGIN CERTIFICATE-----\nAAEC\n".to_string(),
                r#"section end "CERTIFICATE" missing"#,
            ),
            (
                "-----BEGIN CERTIFICATE--\n".to_string(),
                r#"illegal section start: "-----BEGIN CERTIFICATE--\n""#,
            ),
            (pem_section("CERTIFICATE", "A"), "InvalidTrailingPadding"),
        ] {
            fs::write(&path, text).unwrap();
            assert_eq!(
                format!("{:#}", load_cert_chain(&path).unwrap_err()),
                format!("failed to parse certificates from {shown}: {reason}")
            );
            assert_eq!(
                format!("{:#}", load_private_key(&path).unwrap_err()),
                format!("failed to parse private key from {shown}: {reason}")
            );
        }
    }
}
