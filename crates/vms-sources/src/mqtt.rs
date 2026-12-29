//! MQTT subscriber source adapter.
//!
//! Subscribes to a topic (or topic filter) on a broker and publishes an
//! [`Event`] for every message received. `rumqttc`'s event loop reconnects
//! by itself as long as `poll()` keeps being called, so the loop below keeps
//! going through network errors and only stops on cancellation.

use std::time::Duration;

use rumqttc::{
    AsyncClient, Event as MqttEvent, Incoming, MqttOptions, QoS, TlsConfiguration, Transport,
};
use serde::Deserialize;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use vms_core::{
    event::{Event, TopicKey},
    VmsError,
};

/// Configuration for the [`vms_core::SourceType::Mqtt`] adapter.
#[derive(Debug, Clone, Deserialize)]
pub struct MqttSourceConfig {
    pub host: String,
    pub port: u16,
    /// Topic or topic filter (e.g. `"sensors/+/motion"`) to subscribe to.
    pub topic: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub client_id: Option<String>,
    /// `0` = at most once, `1` = at least once, `2` = exactly once. Defaults to `0`.
    #[serde(default)]
    pub qos: u8,
    /// Connect over TLS. Defaults to on for port 8883, the MQTT TLS port.
    pub tls: Option<bool>,
    /// PEM certificate of a private CA the broker's certificate comes from,
    /// trusted on top of the system's roots.
    pub ca_cert: Option<String>,
    /// PEM client certificate and key, for brokers that ask for one.
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
}

impl MqttSourceConfig {
    fn uses_tls(&self) -> bool {
        self.tls.unwrap_or(self.port == 8883)
    }
}

/// Delay before retrying `poll()` after a connection error, so a broker
/// that's unreachable doesn't turn this into a hot spin loop.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

fn qos_from_u8(qos: u8) -> Result<QoS, VmsError> {
    match qos {
        0 => Ok(QoS::AtMostOnce),
        1 => Ok(QoS::AtLeastOnce),
        2 => Ok(QoS::ExactlyOnce),
        other => Err(VmsError::Source(format!(
            "mqtt: invalid qos {other}, expected 0, 1, or 2"
        ))),
    }
}

/// Connect to the broker in `config` and subscribe to its topic.
///
/// A bad broker address can't be detected here, because `AsyncClient::new`
/// only builds local state and doesn't touch the network until the event loop
/// is polled. Connection errors show up inside the loop and are logged, since
/// `rumqttc` reconnects by being polled again. Only config errors such as an
/// invalid QoS are returned.
pub fn spawn(
    source_id: Uuid,
    config: serde_json::Value,
    event_tx: UnboundedSender<Event>,
    cancel: CancellationToken,
) -> Result<JoinHandle<()>, VmsError> {
    let cfg: MqttSourceConfig = serde_json::from_value(config)?;
    let qos = qos_from_u8(cfg.qos)?;

    let client_id = cfg
        .client_id
        .clone()
        .unwrap_or_else(|| format!("reeframe-{source_id}"));
    let mut opts = MqttOptions::new(client_id, cfg.host.clone(), cfg.port);
    opts.set_keep_alive(Duration::from_secs(30));
    if cfg.uses_tls() {
        let client = cfg.client_cert.as_deref().zip(cfg.client_key.as_deref());
        let tls = crate::tls::client_config(cfg.ca_cert.as_deref(), client)?;
        opts.set_transport(Transport::tls_with_config(TlsConfiguration::Rustls(tls)));
    } else if cfg.username.is_some() || cfg.password.is_some() {
        tracing::warn!(
            source_id = %source_id,
            host = %cfg.host,
            "mqtt: credentials are sent without TLS; set \"tls\": true or use port 8883"
        );
    }
    if let (Some(user), Some(pass)) = (&cfg.username, &cfg.password) {
        opts.set_credentials(user.clone(), pass.clone());
    }

    let (client, mut eventloop) = AsyncClient::new(opts, 32);
    let topic = cfg.topic.clone();

    let (host, port) = (cfg.host.clone(), cfg.port);
    let task = tokio::spawn(async move {
        if let Err(e) = vms_core::outbound::policy().check_host(&host, port).await {
            tracing::error!(source_id = %source_id, error = %e, "mqtt: broker refused by the outbound policy");
            return;
        }
        if let Err(e) = client.subscribe(&topic, qos).await {
            tracing::error!(source_id = %source_id, error = %e, "mqtt: failed to queue subscribe");
            return;
        }

        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                result = eventloop.poll() => match result {
                    Ok(MqttEvent::Incoming(Incoming::Publish(publish))) => {
                        let payload = serde_json::json!({
                            "topic": publish.topic,
                            "payload": String::from_utf8_lossy(&publish.payload),
                        });
                        let event =
                            Event::new(&TopicKey::Source(source_id), "mqtt_message", payload);
                        if event_tx.send(event).is_err() {
                            return; // The Event Bus forwarder is gone, so nobody is listening.
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        tracing::warn!(source_id = %source_id, error = %e, "mqtt: connection error, retrying");
                        tokio::time::sleep(RECONNECT_DELAY).await;
                    }
                },
            }
        }
    });

    Ok(task)
}

// -- Tests --

#[cfg(test)]
mod tests {
    use tokio::time::timeout;

    use super::*;

    // Invalid QoS is rejected synchronously, before any connection attempt.
    #[test]
    fn invalid_qos_returns_error() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let config = serde_json::json!({
            "host": "127.0.0.1", "port": 1883, "topic": "t", "qos": 9
        });
        let result = spawn(Uuid::new_v4(), config, tx, CancellationToken::new());
        assert!(result.is_err());
    }

    // Cancellation stops the task promptly even while the connection attempt
    // to an unreachable broker is pending, because `select!` races it against
    // the cancel token.
    #[tokio::test]
    async fn cancel_stops_task_without_a_reachable_broker() {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let config = serde_json::json!({
            "host": "127.0.0.1", "port": 1, "topic": "vms-sources-test/topic"
        });
        let task = spawn(Uuid::new_v4(), config, tx, cancel.clone()).unwrap();

        cancel.cancel();
        timeout(Duration::from_secs(5), task)
            .await
            .expect("task did not stop promptly after cancellation")
            .unwrap();
    }

    /// A TLS listener on loopback with a fresh self-signed certificate for
    /// `localhost`; returns its port, the certificate PEM, and what the
    /// first decrypted bytes from the client were.
    async fn tls_listener() -> (u16, String, tokio::task::JoinHandle<Vec<u8>>) {
        use tokio::io::AsyncReadExt;
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let pem = cert.cert.pem();
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
        let server = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            let mut buf = vec![0u8; 64];
            let n = tls.read(&mut buf).await.unwrap();
            buf.truncate(n);
            buf
        });
        (port, pem, task)
    }

    #[tokio::test]
    async fn tls_connects_to_a_broker_with_a_private_ca() {
        let (port, pem, server) = tls_listener().await;
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let config = serde_json::json!({
            "host": "localhost", "port": port, "topic": "t", "tls": true,
            "ca_cert": pem, "username": "u", "password": "p"
        });
        let task = spawn(Uuid::new_v4(), config, tx, cancel.clone()).unwrap();
        let first = timeout(Duration::from_secs(10), server)
            .await
            .expect("no TLS client arrived")
            .unwrap();
        // 0x10 is an MQTT CONNECT packet, read after the TLS handshake.
        assert_eq!(first.first(), Some(&0x10));
        cancel.cancel();
        task.await.unwrap();
    }

    #[test]
    fn tls_defaults_to_on_for_port_8883_only() {
        let cfg = |port: u16, tls: Option<bool>| MqttSourceConfig {
            host: "b".into(),
            port,
            topic: "t".into(),
            username: None,
            password: None,
            client_id: None,
            qos: 0,
            tls,
            ca_cert: None,
            client_cert: None,
            client_key: None,
        };
        assert!(cfg(8883, None).uses_tls());
        assert!(!cfg(1883, None).uses_tls());
        assert!(cfg(1883, Some(true)).uses_tls());
        assert!(!cfg(8883, Some(false)).uses_tls());
    }
}
