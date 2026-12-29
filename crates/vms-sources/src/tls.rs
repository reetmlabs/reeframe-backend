//! TLS client settings for sources: rustls with aws-lc-rs, the system's
//! trusted roots, plus a CA the source names for brokers with a private one.

use std::sync::Arc;

use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use vms_core::VmsError;

/// A client config trusting the system roots and the PEM certificates in
/// `ca_pem`, presenting the PEM `client` certificate and key if given.
pub fn client_config(
    ca_pem: Option<&str>,
    client: Option<(&str, &str)>,
) -> Result<Arc<ClientConfig>, VmsError> {
    let err = |m: String| VmsError::Source(format!("tls: {m}"));
    let mut roots = RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    roots.add_parsable_certificates(native.certs);
    if let Some(pem) = ca_pem.filter(|p| !p.trim().is_empty()) {
        let certs = CertificateDer::pem_slice_iter(pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| err(format!("ca_cert: {e}")))?;
        if certs.is_empty() {
            return Err(err("ca_cert holds no PEM certificate".into()));
        }
        for cert in certs {
            roots.add(cert).map_err(|e| err(format!("ca_cert: {e}")))?;
        }
    }
    if roots.is_empty() {
        return Err(err("no trusted root certificates; set ca_cert".into()));
    }
    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| err(e.to_string()))?
    .with_root_certificates(roots);
    let config = match client {
        Some((cert_pem, key_pem)) => {
            let chain = CertificateDer::pem_slice_iter(cert_pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| err(format!("client_cert: {e}")))?;
            let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
                .map_err(|e| err(format!("client_key: {e}")))?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| err(format!("client certificate: {e}")))?
        }
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ca_that_is_not_pem_is_refused() {
        assert!(client_config(Some("not a certificate"), None).is_err());
    }

    #[test]
    fn a_private_ca_is_trusted() {
        let cert = rcgen::generate_simple_self_signed(vec!["broker.lan".into()]).unwrap();
        assert!(client_config(Some(&cert.cert.pem()), None).is_ok());
        let key = cert.key_pair.serialize_pem();
        assert!(client_config(Some(&cert.cert.pem()), Some((&cert.cert.pem(), &key))).is_ok());
    }
}
