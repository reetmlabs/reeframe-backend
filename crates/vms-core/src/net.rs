//! Trusted reverse proxies, and the client address behind them.
//!
//! Only a request whose TCP peer is a trusted proxy may name its client in
//! `Forwarded` or `X-Forwarded-For`; anyone else could forge them. The list
//! is empty by default, so the peer is the client.

use std::net::IpAddr;

/// An address or a network in CIDR form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Net {
    addr: IpAddr,
    prefix: u8,
}

impl Net {
    pub(crate) fn parse(s: &str) -> Option<Self> {
        let (addr, prefix) = match s.split_once('/') {
            Some((a, p)) => (
                a.trim().parse::<IpAddr>().ok()?,
                Some(p.trim().parse::<u8>().ok()?),
            ),
            None => (s.trim().parse::<IpAddr>().ok()?, None),
        };
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = prefix.unwrap_or(max);
        (prefix <= max).then_some(Self { addr, prefix })
    }

    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, canonical(ip)) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = u32::MAX
                    .checked_shl(32 - u32::from(self.prefix))
                    .unwrap_or(0);
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = u128::MAX
                    .checked_shl(128 - u32::from(self.prefix))
                    .unwrap_or(0);
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// IPv4-mapped IPv6 addresses as IPv4.
fn canonical(ip: IpAddr) -> IpAddr {
    ip.to_canonical()
}

/// The networks the restream takes viewers from by default: private IPv4,
/// loopback, link-local, shared address space (100.64.0.0/10, used by
/// Tailscale and carrier-grade NAT) and IPv6 unique local.
pub const DEFAULT_RESTREAM_NETWORKS: &[&str] = &[
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "127.0.0.0/8",
    "169.254.0.0/16",
    "100.64.0.0/10",
    "::1/128",
    "fc00::/7",
    "fe80::/10",
];

/// A list of addresses and CIDR networks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Networks(Vec<Net>);

impl Networks {
    /// Parses addresses and CIDR networks; the error names the first bad
    /// entry.
    pub fn parse<S: AsRef<str>>(entries: &[S]) -> Result<Self, String> {
        entries
            .iter()
            .map(|e| {
                Net::parse(e.as_ref()).ok_or_else(|| {
                    format!("{:?}: expected an IP address or a CIDR network", e.as_ref())
                })
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// [`DEFAULT_RESTREAM_NETWORKS`].
    pub fn restream_default() -> Self {
        Self::parse(DEFAULT_RESTREAM_NETWORKS).expect("the defaults parse")
    }

    /// Whether `ip` is in one of the networks; IPv4-mapped IPv6 counts as IPv4.
    pub fn contains(&self, ip: IpAddr) -> bool {
        self.0.iter().any(|n| n.contains(ip))
    }
}

/// The reverse proxies whose forwarding headers are believed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrustedProxies(Vec<Net>);

impl TrustedProxies {
    /// Parses addresses and CIDR networks, such as `10.0.0.5` or
    /// `192.168.1.0/24`; the error names the first bad entry.
    pub fn parse<S: AsRef<str>>(entries: &[S]) -> Result<Self, String> {
        entries
            .iter()
            .map(|e| {
                Net::parse(e.as_ref()).ok_or_else(|| {
                    format!(
                        "trusted proxy {:?}: expected an IP address or a CIDR network",
                        e.as_ref()
                    )
                })
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether `ip` is a trusted proxy.
    pub fn contains(&self, ip: IpAddr) -> bool {
        self.0.iter().any(|n| n.contains(ip))
    }

    /// The client behind `peer`: the peer itself unless it is a trusted
    /// proxy; then the nearest address in the forwarding chain that isn't
    /// one. `forwarded` is the `Forwarded` header, used before
    /// `x_forwarded_for`. Unreadable chains leave the peer.
    pub fn client_ip(
        &self,
        peer: IpAddr,
        forwarded: Option<&str>,
        x_forwarded_for: Option<&str>,
    ) -> IpAddr {
        let peer = canonical(peer);
        if !self.contains(peer) {
            return peer;
        }
        let chain = match forwarded.map(forwarded_for) {
            Some(chain) if !chain.is_empty() => chain,
            _ => x_forwarded_for.map(xff_chain).unwrap_or_default(),
        };
        // Each proxy appends the address it got the request from, so the
        // client is the rightmost address no trusted proxy added.
        let mut client = peer;
        for hop in chain.into_iter().rev() {
            let Some(ip) = hop else {
                return client;
            };
            client = canonical(ip);
            if !self.contains(client) {
                break;
            }
        }
        client
    }
}

/// The addresses of an `X-Forwarded-For` header, left to right; `None` for
/// an entry that isn't an address.
fn xff_chain(header: &str) -> Vec<Option<IpAddr>> {
    header.split(',').map(|s| parse_host(s.trim())).collect()
}

/// The `for=` addresses of a `Forwarded` header (RFC 7239), left to right.
fn forwarded_for(header: &str) -> Vec<Option<IpAddr>> {
    header
        .split(',')
        .filter_map(|element| {
            element.split(';').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                k.trim()
                    .eq_ignore_ascii_case("for")
                    .then(|| parse_host(v.trim().trim_matches('"')))
            })
        })
        .collect()
}

/// An address, maybe with a port, as forwarding headers write it:
/// `1.2.3.4`, `1.2.3.4:80`, `[2001:db8::1]:80` or `2001:db8::1`.
fn parse_host(s: &str) -> Option<IpAddr> {
    if let Ok(ip) = s.parse() {
        return Some(ip);
    }
    if let Some(rest) = s.strip_prefix('[') {
        return rest.split_once(']')?.0.parse().ok();
    }
    s.rsplit_once(':')?.0.parse().ok()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_restream_default_networks_are_local_and_tailscale() {
        let n = Networks::restream_default();
        for inside in [
            "10.1.2.3",
            "172.16.0.9",
            "192.168.1.20",
            "127.0.0.1",
            "169.254.3.4",
            "100.64.0.1",
            "100.127.255.254",
            "::1",
            "fd7a:115c:a1e0::5",
            "fe80::2",
            "::ffff:192.168.1.5",
        ] {
            assert!(n.contains(inside.parse().unwrap()), "{inside}");
        }
        for outside in [
            "8.8.8.8",
            "100.128.0.1",
            "172.32.0.1",
            "2001:db8::1",
            "::ffff:1.1.1.1",
        ] {
            assert!(!n.contains(outside.parse().unwrap()), "{outside}");
        }
        assert!(Networks::parse(&["10.0.0.0/33"]).is_err());
        assert!(!Networks::default().contains("127.0.0.1".parse().unwrap()));
    }

    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn entries_parse_as_addresses_and_networks() {
        let p = TrustedProxies::parse(&["10.0.0.5", "192.168.1.0/24", "fd00::/8"]).unwrap();
        assert!(p.contains(ip("10.0.0.5")));
        assert!(!p.contains(ip("10.0.0.6")));
        assert!(p.contains(ip("192.168.1.200")));
        assert!(p.contains(ip("::ffff:192.168.1.7")));
        assert!(p.contains(ip("fd12::1")));
        assert!(!p.contains(ip("2001:db8::1")));
        for bad in ["proxy.local", "10.0.0.0/33", "10.0.0.1/x"] {
            assert!(TrustedProxies::parse(&[bad]).is_err(), "{bad}");
        }
        assert!(TrustedProxies::default().is_empty());
    }

    #[test]
    fn only_a_trusted_peer_names_the_client() {
        let p = TrustedProxies::parse(&["10.0.0.5", "10.0.1.0/24"]).unwrap();
        let wan = ip("203.0.113.9");
        // Without trust, the headers are ignored.
        assert_eq!(
            TrustedProxies::default().client_ip(ip("10.0.0.5"), None, Some("1.2.3.4")),
            ip("10.0.0.5")
        );
        assert_eq!(p.client_ip(wan, None, Some("192.168.1.2")), wan);
        // Through one proxy, and through two, skipping trusted hops; a forged
        // left entry is ignored.
        assert_eq!(p.client_ip(ip("10.0.0.5"), None, Some("203.0.113.9")), wan);
        assert_eq!(
            p.client_ip(ip("10.0.0.5"), None, Some("6.6.6.6, 203.0.113.9, 10.0.1.4")),
            wan
        );
        // Forwarded wins over X-Forwarded-For, with ports and quotes.
        assert_eq!(
            p.client_ip(
                ip("10.0.0.5"),
                Some("for=\"[2001:db8::7]:4711\";proto=https"),
                Some("1.1.1.1")
            ),
            ip("2001:db8::7")
        );
        assert_eq!(
            p.client_ip(ip("10.0.0.5"), Some("for=203.0.113.9:5000"), None),
            wan
        );
        // An unreadable hop stops the walk at the last good address.
        assert_eq!(
            p.client_ip(ip("10.0.0.5"), None, Some("unknown")),
            ip("10.0.0.5")
        );
        // No header: the proxy itself.
        assert_eq!(p.client_ip(ip("10.0.0.5"), None, None), ip("10.0.0.5"));
    }
}
