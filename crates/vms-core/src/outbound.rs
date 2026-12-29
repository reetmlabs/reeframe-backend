//! Where the backend may connect to and write files on behalf of a user's
//! configuration (webhooks, polled APIs, SFTP, SMTP, S3, MQTT, Home
//! Assistant, local folders). Loopback, link-local (including the cloud
//! metadata address 169.254.169.254), unspecified and multicast addresses are
//! refused unless allowlisted; LAN addresses are allowed. Files stay under the
//! configured roots.

use std::net::{IpAddr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::net::Net;

/// The rules for outbound connections and local files.
#[derive(Debug, Clone, Default)]
pub struct OutboundPolicy {
    /// Addresses or networks allowed although they are internal.
    allow: Vec<Net>,
    /// Folders local destinations and file watchers may use. `None` allows any.
    file_roots: Option<Vec<PathBuf>>,
    /// Nothing is checked; the policy before the daemon installs one.
    open: bool,
}

static POLICY: RwLock<Option<Arc<OutboundPolicy>>> = RwLock::new(None);

/// Makes `policy` the one every check uses.
pub fn install(policy: OutboundPolicy) {
    *POLICY.write().unwrap() = Some(Arc::new(policy));
}

/// The installed policy. Before the daemon installs one (in library tests),
/// nothing is refused.
pub fn policy() -> Arc<OutboundPolicy> {
    POLICY.read().unwrap().clone().unwrap_or_else(|| {
        Arc::new(OutboundPolicy {
            open: true,
            ..Default::default()
        })
    })
}

impl OutboundPolicy {
    /// A policy allowing the internal addresses and networks in `allow` and
    /// files under `file_roots`. The error names the first bad entry.
    pub fn new<S: AsRef<str>>(allow: &[S], file_roots: Vec<PathBuf>) -> Result<Self, String> {
        let allow = allow
            .iter()
            .map(|e| {
                Net::parse(e.as_ref()).ok_or_else(|| {
                    format!(
                        "outbound allowlist {:?}: expected an IP address or a CIDR network",
                        e.as_ref()
                    )
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            allow,
            file_roots: Some(file_roots),
            open: false,
        })
    }

    /// Refuses an internal address that isn't allowlisted.
    pub fn check_ip(&self, ip: IpAddr) -> Result<(), String> {
        let ip = ip.to_canonical();
        if self.open || !is_internal(ip) || self.allow.iter().any(|n| n.contains(ip)) {
            return Ok(());
        }
        Err(format!(
            "{ip} is a loopback, link-local or otherwise internal address; add it to network.outbound_allowlist to allow it"
        ))
    }

    /// Resolves `host` and keeps the addresses this policy allows; an error
    /// when none is left.
    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|e| format!("cannot resolve {host}: {e}"))?
            .collect();
        let mut refused = None;
        let allowed: Vec<SocketAddr> = addrs
            .into_iter()
            .filter(|a| match self.check_ip(a.ip()) {
                Ok(()) => true,
                Err(e) => {
                    refused = Some(e);
                    false
                }
            })
            .collect();
        if allowed.is_empty() {
            return Err(refused.unwrap_or_else(|| format!("{host} has no address")));
        }
        Ok(allowed)
    }

    /// Refuses a host that resolves only to addresses this policy refuses.
    pub async fn check_host(&self, host: &str, port: u16) -> Result<(), String> {
        if self.open {
            return Ok(());
        }
        self.resolve(host, port).await.map(|_| ())
    }

    /// Refuses a URL whose host is a refused address literal or `localhost`.
    /// Host names are checked when they resolve, by [`GuardedResolver`].
    pub fn check_url_literal(&self, url: &reqwest::Url) -> Result<(), String> {
        match url.host() {
            Some(url::Host::Ipv4(ip)) => self.check_ip(ip.into()),
            Some(url::Host::Ipv6(ip)) => self.check_ip(ip.into()),
            Some(url::Host::Domain(d)) if d.eq_ignore_ascii_case("localhost") => {
                self.check_ip(IpAddr::from([127, 0, 0, 1]))
            }
            Some(_) => Ok(()),
            None => Err(format!("{url} has no host")),
        }
    }

    /// `path` if it lies under one of the file roots, following symbolic
    /// links of the part that exists. Relative paths and `..` are refused.
    pub fn check_path(&self, path: &Path) -> Result<PathBuf, String> {
        let Some(roots) = self.file_roots.as_ref().filter(|_| !self.open) else {
            return Ok(path.to_path_buf());
        };
        if !path.is_absolute() || path.components().any(|c| c == Component::ParentDir) {
            return Err(format!(
                "{}: expected an absolute path without ..",
                path.display()
            ));
        }
        let resolved = resolve_existing(path);
        let inside = roots.iter().any(|root| {
            let root = std::fs::canonicalize(root).unwrap_or_else(|_| root.clone());
            resolved.starts_with(&root)
        });
        if inside {
            Ok(path.to_path_buf())
        } else {
            Err(format!(
                "{} is outside the folders allowed by files.allowed_roots",
                path.display()
            ))
        }
    }
}

/// `path` with its longest existing prefix replaced by its real location.
fn resolve_existing(path: &Path) -> PathBuf {
    let mut existing = path.to_path_buf();
    let mut rest = Vec::new();
    while !existing.exists() {
        match (
            existing.file_name().map(|n| n.to_os_string()),
            existing.parent(),
        ) {
            (Some(name), Some(parent)) => {
                rest.push(name);
                existing = parent.to_path_buf();
            }
            _ => break,
        }
    }
    let mut resolved = std::fs::canonicalize(&existing).unwrap_or(existing);
    for name in rest.into_iter().rev() {
        resolved.push(name);
    }
    resolved
}

/// Loopback, link-local, unspecified, broadcast and multicast addresses.
fn is_internal(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.octets()[0] == 0
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || v6.is_unicast_link_local()
        }
    }
}

/// A DNS resolver for HTTP clients that drops the addresses the installed
/// policy refuses.
pub struct GuardedResolver;

impl reqwest::dns::Resolve for GuardedResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let addrs = policy()
                .resolve(name.as_str(), 0)
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Checks the URL `url` against the installed policy before a request: it
/// must parse, and an address literal in it must be allowed.
pub fn check_url(url: &str) -> Result<(), String> {
    let parsed = reqwest::Url::parse(url).map_err(|e| format!("invalid URL: {e}"))?;
    policy().check_url_literal(&parsed)
}

/// An HTTP client builder that resolves through [`GuardedResolver`] and
/// refuses redirects to refused address literals. Callers still check the
/// first URL with [`OutboundPolicy::check_url_literal`].
pub fn http_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .dns_resolver(Arc::new(GuardedResolver))
        .redirect(reqwest::redirect::Policy::custom(|attempt| {
            if attempt.previous().len() >= 10 {
                attempt.error("too many redirects")
            } else if let Err(e) = policy().check_url_literal(attempt.url()) {
                attempt.error(e)
            } else {
                attempt.follow()
            }
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strict(allow: &[&str]) -> OutboundPolicy {
        OutboundPolicy::new(allow, vec![]).unwrap()
    }

    #[test]
    fn internal_addresses_are_refused_and_lan_ones_allowed() {
        let p = strict(&[]);
        for ip in [
            "127.0.0.1",
            "127.1.2.3",
            "::1",
            "169.254.169.254",
            "fe80::1",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "255.255.255.255",
            "::ffff:127.0.0.1",
        ] {
            assert!(p.check_ip(ip.parse().unwrap()).is_err(), "{ip}");
        }
        for ip in [
            "192.168.1.10",
            "10.0.0.5",
            "172.16.3.4",
            "fd00::5",
            "8.8.8.8",
        ] {
            assert!(p.check_ip(ip.parse().unwrap()).is_ok(), "{ip}");
        }
    }

    #[test]
    fn the_allowlist_opens_named_internal_addresses() {
        let p = strict(&["127.0.0.1", "169.254.0.0/16"]);
        assert!(p.check_ip("127.0.0.1".parse().unwrap()).is_ok());
        assert!(p.check_ip("169.254.169.254".parse().unwrap()).is_ok());
        assert!(p.check_ip("127.0.0.2".parse().unwrap()).is_err());
        assert!(OutboundPolicy::new(&["not-an-ip"], vec![]).is_err());
    }

    #[test]
    fn url_literals_and_localhost_are_checked() {
        let p = strict(&[]);
        let url = |s: &str| reqwest::Url::parse(s).unwrap();
        assert!(p
            .check_url_literal(&url("http://169.254.169.254/latest"))
            .is_err());
        assert!(p.check_url_literal(&url("http://[::1]:8080/")).is_err());
        assert!(p.check_url_literal(&url("http://LOCALHOST/")).is_err());
        assert!(p.check_url_literal(&url("http://192.168.1.2/hook")).is_ok());
        assert!(p
            .check_url_literal(&url("https://hooks.example.com/x"))
            .is_ok());
    }

    #[tokio::test]
    async fn a_name_resolving_only_to_loopback_is_refused() {
        let p = strict(&[]);
        assert!(p.check_host("localhost", 80).await.is_err());
        assert!(strict(&["127.0.0.0/8", "::1"])
            .check_host("localhost", 80)
            .await
            .is_ok());
    }

    /// The only test that installs a policy, so the others see their own.
    #[tokio::test]
    async fn the_guarded_client_does_not_reach_a_name_for_loopback() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        install(strict(&[]));
        let client = http_client_builder().build().unwrap();
        let err = client
            .get(format!("http://localhost:{port}/"))
            .send()
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("internal address"), "{err:?}");
        assert!(check_url(&format!("http://127.0.0.1:{port}/")).is_err());
        assert!(check_url("http://192.168.1.20/hook").is_ok());
    }

    #[test]
    fn files_must_stay_under_a_root() {
        let base = std::env::temp_dir().join(format!("outbound-{}", uuid::Uuid::new_v4()));
        let root = base.join("exports");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(base.join("other")).unwrap();
        std::os::unix::fs::symlink(base.join("other"), root.join("escape")).unwrap();
        let p = OutboundPolicy::new::<&str>(&[], vec![root.clone()]).unwrap();

        assert!(p.check_path(&root.join("cam1/new/clip.mp4")).is_ok());
        assert!(p.check_path(&base.join("other/clip.mp4")).is_err());
        assert!(p.check_path(&root.join("escape/clip.mp4")).is_err());
        assert!(p.check_path(&root.join("../other")).is_err());
        assert!(p.check_path(Path::new("relative/path")).is_err());
        std::fs::remove_dir_all(base).ok();
    }
}
