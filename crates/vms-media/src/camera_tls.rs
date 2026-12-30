//! Pinning `rtsps://` cameras' certificates on first use, like SSH host
//! keys. The pin is the engine's `fingerprint=` source option in the camera
//! URL; the engine then refuses any other certificate.

use std::sync::Arc;
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use sha2::{Digest, Sha256};

/// The port of `rtsps://` URLs that name none.
const RTSPS_PORT: u16 = 322;

/// How a camera URL's certificate is checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pin {
    /// Not `rtsps://`.
    NotTls,
    /// Pinned to this fingerprint.
    Pinned(String),
    /// `verify=0`: any certificate, by the user's choice.
    AnyCert,
    /// `rtsps://` without a pin yet.
    Unpinned,
}

/// How `url` checks the camera's certificate, from its source options.
pub fn pin_of(url: &str) -> Pin {
    if !url
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("rtsps://")
    {
        return Pin::NotTls;
    }
    let options = url.split_once('#').map_or("", |(_, o)| o);
    let mut pin = Pin::Unpinned;
    for (key, value) in options.split(['#', '&']).filter_map(|p| p.split_once('=')) {
        match key {
            "fingerprint" => return Pin::Pinned(value.to_owned()),
            "verify" if value == "0" => pin = Pin::AnyCert,
            _ => {}
        }
    }
    pin
}

/// `url` with `fingerprint` added as a source option.
pub fn with_pin(url: &str, fingerprint: &str) -> String {
    let sep = if url.contains('#') { '&' } else { '#' };
    format!("{url}{sep}fingerprint={fingerprint}")
}

/// Whether two fingerprints are the same, ignoring case and colons.
pub fn same_fingerprint(a: &str, b: &str) -> bool {
    let norm = |s: &str| s.replace(':', "").to_ascii_uppercase();
    norm(a) == norm(b)
}

/// Connects to the `rtsps://` camera at `url` and returns the SHA-256 of the
/// certificate it presents, uppercase hex pairs joined by `:`. The
/// certificate isn't judged; the handshake's signature is still checked.
pub async fn fetch_fingerprint(url: &str, timeout: Duration) -> Result<String, String> {
    let (host, port) = host_port(url).ok_or("not an rtsps:// URL with a host")?;
    let work = async {
        let tcp = tokio::net::TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| format!("cannot connect to {host}:{port}: {e}"))?;
        let name = ServerName::try_from(host.clone())
            .map_err(|_| format!("{host} is not a valid server name"))?;
        let tls = tokio_rustls::TlsConnector::from(client_config())
            .connect(name, tcp)
            .await
            .map_err(|e| format!("TLS handshake with {host}:{port} failed: {e}"))?;
        let leaf = tls
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .ok_or("the camera sent no certificate")?;
        Ok(fingerprint(leaf))
    };
    tokio::time::timeout(timeout, work)
        .await
        .map_err(|_| format!("no TLS answer from {host}:{port} in time"))?
}

/// SHA-256 of `der`, uppercase hex pairs joined by `:`.
pub fn fingerprint(der: &[u8]) -> String {
    Sha256::digest(der)
        .iter()
        .map(|b| format!("{b:02X}"))
        .collect::<Vec<_>>()
        .join(":")
}

/// The host (brackets off an IPv6 literal) and port of an `rtsps://` URL.
fn host_port(url: &str) -> Option<(String, u16)> {
    let rest = url.trim().strip_prefix("rtsps://").or_else(|| {
        url.trim()
            .get(..8)
            .filter(|s| s.eq_ignore_ascii_case("rtsps://"))
            .map(|_| &url.trim()[8..])
    })?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let (host, port) = if let Some(v6) = hostport.strip_prefix('[') {
        let (h, tail) = v6.split_once(']')?;
        (h, tail.strip_prefix(':'))
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (hostport, None),
        }
    };
    let port = match port {
        Some(p) => p.parse().ok()?,
        None => RTSPS_PORT,
    };
    (!host.is_empty()).then(|| (host.to_owned(), port))
}

fn client_config() -> Arc<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("the default provider supports the default versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCert(provider)))
        .with_no_client_auth();
    Arc::new(config)
}

/// Takes any certificate, so its fingerprint can be read; signatures are
/// still verified, so the peer holds the certificate's key.
#[derive(Debug)]
struct AnyCert(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for AnyCert {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_adds_pins() {
        assert_eq!(pin_of("rtsp://cam/x"), Pin::NotTls);
        assert_eq!(pin_of("rtsps://cam/x"), Pin::Unpinned);
        assert_eq!(pin_of("RTSPS://cam/x#backchannel=1"), Pin::Unpinned);
        assert_eq!(pin_of("rtsps://cam/x#verify=0"), Pin::AnyCert);
        assert_eq!(
            pin_of("rtsps://cam/x#media=video&fingerprint=AB:CD"),
            Pin::Pinned("AB:CD".into())
        );
        assert_eq!(
            with_pin("rtsps://cam/x", "AB"),
            "rtsps://cam/x#fingerprint=AB"
        );
        assert_eq!(
            with_pin("rtsps://cam/x#media=video", "AB"),
            "rtsps://cam/x#media=video&fingerprint=AB"
        );
        assert!(same_fingerprint("ab:cd", "ABCD"));
        assert!(!same_fingerprint("ab:cd", "ABCE"));
    }

    #[test]
    fn finds_host_and_port() {
        assert_eq!(
            host_port("rtsps://u:p@cam.lan/x"),
            Some(("cam.lan".into(), 322))
        );
        assert_eq!(
            host_port("rtsps://10.0.0.5:8322/x#fingerprint=A"),
            Some(("10.0.0.5".into(), 8322))
        );
        assert_eq!(
            host_port("rtsps://[fe80::1]:9000/x"),
            Some(("fe80::1".into(), 9000))
        );
        assert_eq!(
            host_port("rtsps://[fe80::1]/x"),
            Some(("fe80::1".into(), 322))
        );
        assert_eq!(host_port("rtsp://cam/x"), None);
    }
}
