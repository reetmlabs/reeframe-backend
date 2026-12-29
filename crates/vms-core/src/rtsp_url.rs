//! Camera RTSP URLs: putting credentials in and comparing hosts.

/// `base_url` with `username:password@` after the scheme when both are set,
/// percent-encoded so characters such as `@`, `:` or `/` stay inside the
/// user info.
pub fn with_credentials(base_url: &str, username: Option<&str>, password: Option<&str>) -> String {
    let (Some(u), Some(p)) = (username, password) else {
        return base_url.to_string();
    };
    for scheme in ["rtsp://", "rtsps://"] {
        if let Some(rest) = base_url.strip_prefix(scheme) {
            return format!("{scheme}{}:{}@{rest}", encode(u), encode(p));
        }
    }
    base_url.to_string()
}

/// Percent-encodes everything but RFC 3986 unreserved characters.
fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// The lowercase host of an RTSP URL, without user info or port.
pub fn host(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?', '#']).next()?;
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = if let Some(v6) = hostport.strip_prefix('[') {
        v6.split(']').next()?
    } else {
        hostport.split(':').next()?
    };
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

/// Whether any URL in `after` points at a host none of `before` does, so a
/// stored password would be sent somewhere new.
pub fn moves_to_new_host(before: &[&str], after: &[&str]) -> bool {
    let known: Vec<String> = before.iter().filter_map(|u| host(u)).collect();
    after
        .iter()
        .filter_map(|u| host(u))
        .any(|h| !known.contains(&h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_are_percent_encoded() {
        assert_eq!(
            with_credentials("rtsp://cam.lan/s1", Some("admin"), Some("p@ss:w/rd#1%")),
            "rtsp://admin:p%40ss%3Aw%2Frd%231%25@cam.lan/s1"
        );
        assert_eq!(
            with_credentials("rtsps://cam.lan:322/s", Some("a b"), Some("x")),
            "rtsps://a%20b:x@cam.lan:322/s"
        );
        assert_eq!(
            with_credentials("rtsp://cam/s", Some("u"), None),
            "rtsp://cam/s"
        );
        assert_eq!(
            with_credentials("http://cam/s", Some("u"), Some("p")),
            "http://cam/s"
        );
    }

    #[test]
    fn hosts_ignore_user_info_port_and_case() {
        assert_eq!(host("rtsp://u:p@Cam.LAN:554/s").as_deref(), Some("cam.lan"));
        assert_eq!(host("rtsp://[fe80::1]:554/s").as_deref(), Some("fe80::1"));
        assert_eq!(host("rtsp://10.0.0.5").as_deref(), Some("10.0.0.5"));
        assert_eq!(host("not a url"), None);
    }

    #[test]
    fn a_new_host_is_noticed() {
        let before = ["rtsp://10.0.0.5:554/main", "rtsp://10.0.0.5/sub"];
        assert!(!moves_to_new_host(&before, &["rtsp://10.0.0.5:8554/other"]));
        assert!(moves_to_new_host(&before, &["rtsp://evil.example/main"]));
        assert!(moves_to_new_host(
            &before,
            &["rtsp://10.0.0.5/main", "rtsp://10.0.0.6/sub"]
        ));
    }
}
