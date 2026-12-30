//! The reeflow RTSP restream server's rules: viewers only from the allowed
//! networks, only on restreaming paths, with the site's restream credentials.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use reeflow::{PathAccess, RtspHosts};

/// The user and password RTSP viewers authenticate with.
#[derive(Clone, PartialEq, Eq)]
pub struct RestreamCredentials {
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for RestreamCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestreamCredentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// RTSPS for the restream: the API's certificate and key, the fingerprint
/// clients pin, and whether viewers outside the LAN may connect.
#[derive(Clone, PartialEq, Eq)]
pub struct RestreamTls {
    /// SHA-256 of the leaf certificate, uppercase hex pairs joined by `:`.
    pub fingerprint_sha256: String,
    pub allow_outside: bool,
    /// The certificate chain, PEM, leaf first.
    pub cert_pem: String,
    /// The private key, PEM.
    pub key_pem: String,
}

impl std::fmt::Debug for RestreamTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestreamTls")
            .field("fingerprint_sha256", &self.fingerprint_sha256)
            .field("allow_outside", &self.allow_outside)
            .finish_non_exhaustive()
    }
}

/// Who may watch the restream.
pub(crate) struct Viewers {
    /// Digest credentials; none asked when `None`.
    pub credentials: Option<RestreamCredentials>,
    /// Also take Digest viewers that send no `qop` (RFC 2069).
    pub digest_rfc2069: bool,
    pub proxies: Arc<vms_core::net::TrustedProxies>,
    pub networks: Arc<vms_core::net::Networks>,
    pub allow_outside: bool,
}

/// The server's rules: viewers from `networks` only, unless `allow_outside`,
/// the paths in `served` only, with Digest and `credentials` when given.
pub(crate) fn hosts(viewers: Viewers, served: Arc<Mutex<HashSet<String>>>) -> RtspHosts {
    let Viewers {
        credentials,
        digest_rfc2069,
        proxies,
        networks,
        allow_outside,
    } = viewers;
    let users = credentials.clone();
    let digest = match (&credentials, digest_rfc2069) {
        (None, _) => None,
        (Some(_), false) => Some(PathAccess::Digest),
        (Some(_), true) => Some(PathAccess::DigestRfc2069),
    };
    RtspHosts {
        accept: Some(Box::new(move |peer: SocketAddr| {
            accept_peer(peer, &proxies, &networks, allow_outside)
        })),
        path: Some(Box::new(move |path: &str, _peer| {
            path_access(&served, digest, path)
        })),
        password: Some(Box::new(move |_path: &str, user: &str| {
            users
                .as_ref()
                .filter(|c| c.username == user)
                .map(|c| c.password.clone())
        })),
    }
}

/// How `path` may be read: only while it is served, with `digest` when the
/// site has restream credentials.
fn path_access(
    served: &Mutex<HashSet<String>>,
    digest: Option<PathAccess>,
    path: &str,
) -> PathAccess {
    if !served.lock().unwrap().contains(path) {
        PathAccess::NotServed
    } else {
        digest.unwrap_or(PathAccess::Open)
    }
}

/// Whether a viewer from `peer` may connect. A trusted HTTP proxy is refused
/// even with `allow_outside`: RTSP can't say who is behind it.
fn accept_peer(
    peer: SocketAddr,
    proxies: &vms_core::net::TrustedProxies,
    networks: &vms_core::net::Networks,
    allow_outside: bool,
) -> bool {
    if proxies.contains(peer.ip()) {
        tracing::warn!(peer = %peer, "Refused an RTSP viewer through a trusted proxy, which can't name the viewer");
        return false;
    }
    if allow_outside || networks.contains(peer.ip()) {
        return true;
    }
    tracing::warn!(peer = %peer, "Refused an RTSP viewer from outside rtsp.allowed_networks");
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEER: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 40000);

    #[test]
    fn viewers_need_an_allowed_network_or_allow_outside_and_proxies_never_pass() {
        use vms_core::net::Networks;
        let outside: SocketAddr = "8.8.8.8:5000".parse().unwrap();
        let lan: SocketAddr = "192.168.1.5:5000".parse().unwrap();
        let tailnet: SocketAddr = "100.101.102.103:5000".parse().unwrap();
        let none = vms_core::net::TrustedProxies::default();
        let default = Networks::restream_default();
        assert!(!accept_peer(outside, &none, &default, false));
        assert!(accept_peer(outside, &none, &default, true));
        assert!(accept_peer(lan, &none, &default, false));
        assert!(accept_peer(tailnet, &none, &default, false));
        let office = Networks::parse(&["192.168.1.0/28", "8.8.8.8"]).unwrap();
        assert!(accept_peer(lan, &none, &office, false));
        assert!(accept_peer(outside, &none, &office, false));
        assert!(!accept_peer(tailnet, &none, &office, false));
        assert!(!accept_peer(
            "192.168.1.20:1".parse().unwrap(),
            &none,
            &office,
            false
        ));
        let proxy = vms_core::net::TrustedProxies::parse(&["192.168.1.5"]).unwrap();
        assert!(!accept_peer(lan, &proxy, &default, true));
    }

    #[test]
    fn only_restreaming_paths_are_served_to_the_site_user() {
        let c = RestreamCredentials {
            username: "restream".into(),
            password: "secret".into(),
        };
        let served = Arc::new(Mutex::new(HashSet::from(["cam1".to_string()])));
        let proxies = Arc::new(vms_core::net::TrustedProxies::parse(&["192.168.1.9"]).unwrap());
        let networks = Arc::new(vms_core::net::Networks::restream_default());
        let viewers = |credentials, digest_rfc2069| Viewers {
            credentials,
            digest_rfc2069,
            proxies: proxies.clone(),
            networks: networks.clone(),
            allow_outside: false,
        };
        let h = hosts(viewers(Some(c.clone()), false), served.clone());
        let (path, password, accept) = (h.path.unwrap(), h.password.unwrap(), h.accept.unwrap());
        assert_eq!(path("cam2", PEER), PathAccess::NotServed);
        assert_eq!(path("cam1", PEER), PathAccess::Digest);
        assert_eq!(password("cam1", "restream").as_deref(), Some("secret"));
        assert_eq!(password("cam1", "admin"), None);
        served.lock().unwrap().clear();
        assert_eq!(path("cam1", PEER), PathAccess::NotServed);
        assert!(accept(PEER));
        assert!(!accept("8.8.8.8:554".parse().unwrap()));
        assert!(!accept("192.168.1.9:40000".parse().unwrap()));

        served.lock().unwrap().insert("cam1".into());
        let open = hosts(viewers(None, false), served.clone()).path.unwrap();
        assert_eq!(open("cam1", PEER), PathAccess::Open);
        let legacy = hosts(viewers(Some(c.clone()), true), served.clone())
            .path
            .unwrap();
        assert_eq!(legacy("cam1", PEER), PathAccess::DigestRfc2069);
        assert_eq!(legacy("cam2", PEER), PathAccess::NotServed);
        let open = hosts(viewers(None, true), served).path.unwrap();
        assert_eq!(open("cam1", PEER), PathAccess::Open);
        assert!(!format!("{c:?}").contains("secret"));
    }
}
