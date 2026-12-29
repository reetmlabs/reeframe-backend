//! The reeflow RTSP restream server's rules: viewers only from the LAN, only
//! on restreaming paths, with the site's restream credentials.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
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

/// Whether this reeflow SDK's RTSP server can serve RTSPS. Its server takes
/// no TLS settings yet, so the restream is plain RTSP.
pub const RTSPS_SUPPORTED: bool = false;

/// RTSPS for the restream: the fingerprint of the certificate clients pin,
/// and whether viewers outside the LAN may connect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestreamTls {
    /// SHA-256 of the leaf certificate, uppercase hex pairs joined by `:`.
    pub fingerprint_sha256: String,
    pub allow_outside: bool,
}

/// The server's rules: viewers from the LAN only, unless `allow_outside`,
/// the paths in `served` only, with Digest and `credentials` when given.
pub(crate) fn hosts(
    credentials: Option<RestreamCredentials>,
    served: Arc<Mutex<HashSet<String>>>,
    proxies: Arc<vms_core::net::TrustedProxies>,
    allow_outside: bool,
) -> RtspHosts {
    let users = credentials.clone();
    RtspHosts {
        accept: Some(Box::new(move |peer: SocketAddr| {
            accept_peer(peer, &proxies, allow_outside)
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
    allow_outside: bool,
) -> bool {
    if proxies.contains(peer.ip()) {
        tracing::warn!(peer = %peer, "Refused an RTSP viewer through a trusted proxy, which can't name the viewer");
        return false;
    }
    if allow_outside || is_lan(peer.ip()) {
        return true;
    }
    tracing::warn!(peer = %peer, "Refused an RTSP viewer from outside the LAN");
    false
}

/// True for addresses on the local network: private, loopback, link-local
/// and IPv6 unique local.
pub(crate) fn is_lan(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private() || v4.is_loopback() || v4.is_link_local(),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => is_lan(IpAddr::V4(v4)),
            None => {
                v6.is_loopback()
                    || (v6.segments()[0] & 0xfe00) == 0xfc00
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEER: SocketAddr = SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 40000);

    #[test]
    fn outside_viewers_need_allow_outside_and_proxies_never_pass() {
        let outside: SocketAddr = "8.8.8.8:5000".parse().unwrap();
        let lan: SocketAddr = "192.168.1.5:5000".parse().unwrap();
        let none = vms_core::net::TrustedProxies::default();
        assert!(!accept_peer(outside, &none, false));
        assert!(accept_peer(outside, &none, true));
        assert!(accept_peer(lan, &none, false));
        let proxy = vms_core::net::TrustedProxies::parse(&["192.168.1.5"]).unwrap();
        assert!(!accept_peer(lan, &proxy, true));
    }

    #[test]
    fn only_local_network_addresses_are_lan() {
        for lan in [
            "10.1.2.3",
            "172.16.0.9",
            "192.168.1.20",
            "127.0.0.1",
            "169.254.3.4",
            "::1",
            "fd12::1",
            "fe80::2",
            "::ffff:192.168.1.5",
        ] {
            assert!(is_lan(lan.parse().unwrap()), "{lan}");
        }
        for wan in [
            "8.8.8.8",
            "100.64.0.1",
            "172.32.0.1",
            "2001:db8::1",
            "::ffff:1.1.1.1",
        ] {
            assert!(!is_lan(wan.parse().unwrap()), "{wan}");
        }
    }

    #[test]
    fn only_restreaming_paths_are_served_to_the_site_user() {
        let c = RestreamCredentials {
            username: "restream".into(),
            password: "secret".into(),
        };
        let served = Arc::new(Mutex::new(HashSet::from(["cam1".to_string()])));
        let proxies = Arc::new(vms_core::net::TrustedProxies::parse(&["192.168.1.9"]).unwrap());
        let h = hosts(Some(c.clone()), served.clone(), proxies.clone(), false);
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
        let open = hosts(None, served, proxies, false).path.unwrap();
        assert_eq!(open("cam1", PEER), PathAccess::Open);
        assert!(!format!("{c:?}").contains("secret"));
    }
}
