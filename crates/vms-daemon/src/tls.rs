//! The TLS crypto provider: aws-lc-rs, which offers the hybrid post-quantum
//! key exchange X25519MLKEM768 first and keeps X25519 and P-256 for peers
//! without it.

use std::sync::Arc;

use rustls::crypto::CryptoProvider;

/// The provider every TLS connection of the daemon uses.
pub(crate) fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// Makes [`provider`] the process default, for TLS clients that take it from
/// there instead of being given one.
pub(crate) fn install_default() {
    // Fails only when a provider is installed already, which is the same one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use rustls::NamedGroup;

    /// A server for `localhost` offering only `groups`, and its certificate.
    fn tls_server(groups: &[NamedGroup]) -> (Arc<rustls::ServerConfig>, CertificateDer<'static>) {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let der = CertificateDer::from(cert.cert.der().to_vec());
        let key = PrivateKeyDer::try_from(cert.key_pair.serialize_der()).unwrap();
        let mut provider = (*provider()).clone();
        provider.kx_groups.retain(|g| groups.contains(&g.name()));
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key)
            .unwrap();
        (Arc::new(config), der)
    }

    /// Runs a handshake in memory with the daemon's provider on the client
    /// side; the group both sides agreed on.
    fn handshake(server: Arc<rustls::ServerConfig>, root: CertificateDer<'static>) -> NamedGroup {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(root).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut client = rustls::ClientConnection::new(
            Arc::new(client),
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = rustls::ServerConnection::new(server).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut buf = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut buf).unwrap();
            }
            let mut rd = &buf[..];
            while !rd.is_empty() {
                server.read_tls(&mut rd).unwrap();
            }
            server.process_new_packets().unwrap();
            let mut buf = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut buf).unwrap();
            }
            let mut rd = &buf[..];
            while !rd.is_empty() {
                client.read_tls(&mut rd).unwrap();
            }
            client.process_new_packets().unwrap();
        }
        let group = client.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(
            server.negotiated_key_exchange_group().unwrap().name(),
            group
        );
        group
    }

    #[test]
    fn the_provider_offers_the_hybrid_group_first() {
        let names: Vec<_> = provider().kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(names[0], NamedGroup::X25519MLKEM768, "{names:?}");
        assert!(names.contains(&NamedGroup::X25519), "{names:?}");
        assert!(names.contains(&NamedGroup::secp256r1), "{names:?}");
    }

    #[test]
    fn a_handshake_agrees_on_x25519mlkem768() {
        let all: Vec<_> = provider().kx_groups.iter().map(|g| g.name()).collect();
        let (server, root) = tls_server(&all);
        assert_eq!(handshake(server, root), NamedGroup::X25519MLKEM768);
    }

    #[test]
    fn a_classical_peer_gets_x25519_or_p256() {
        let (server, root) = tls_server(&[NamedGroup::X25519]);
        assert_eq!(handshake(server, root), NamedGroup::X25519);
        let (server, root) = tls_server(&[NamedGroup::secp256r1]);
        assert_eq!(handshake(server, root), NamedGroup::secp256r1);
    }
}
