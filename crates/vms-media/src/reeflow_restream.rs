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

/// The server's rules: viewers from `networks` only, unless `allow_outside`,
/// the paths in `served` only, with Digest and `credentials` when given.
pub(crate) fn hosts(
    credentials: Option<RestreamCredentials>,
    served: Arc<Mutex<HashSet<String>>>,
    proxies: Arc<vms_core::net::TrustedProxies>,
    networks: Arc<vms_core::net::Networks>,
    allow_outside: bool,
) -> RtspHosts {
    let users = credentials.clone();
    RtspHosts {
        accept: Some(Box::new(move |peer: SocketAddr| {
            accept_peer(peer, &proxies, &networks, allow_outside)
        })),
        path: Some(Box::new(move |path: &str, _peer| {
            path_access(&served, credentials.is_some(), path)
        })),
        password: Some(Box::new(move |_path: &str, user: &str| {
            users
                .as_ref()
                .filter(|c| c.username == user)
                .map(|c| c.password.clone())
        })),
    }
}

/// How `path` may be read: only while it is served, with Digest when the
/// site has restream credentials.
fn path_access(served: &Mutex<HashSet<String>>, digest: bool, path: &str) -> PathAccess {
    if !served.lock().unwrap().contains(path) {
        PathAccess::NotServed
    } else if digest {
        PathAccess::Digest
    } else {
        PathAccess::Open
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
        let h = hosts(
            Some(c.clone()),
            served.clone(),
            proxies.clone(),
            networks.clone(),
            false,
        );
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
        let open = hosts(None, served, proxies, networks, false).path.unwrap();
        assert_eq!(open("cam1", PEER), PathAccess::Open);
        assert!(!format!("{c:?}").contains("secret"));
    }
}
