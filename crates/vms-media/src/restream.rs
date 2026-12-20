//! Restream addressing shared by the RTSP restream and WebRTC: which of a
//! camera's streams, its path, and the host and port clients reach.

use uuid::Uuid;

// -- StreamQuality --

/// Which of a camera's two streams a restream or viewer uses.
///
/// Cameras typically allow only two concurrent RTSP sessions, used by the main
/// (live/recording) stream and the optional sub stream, so restreams share
/// those connections instead of opening their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamQuality {
    /// Full resolution, on the same connection recording uses. Meant for
    /// full-screen live view.
    Main,
    /// The camera's low-resolution sub-stream, when configured. Meant for
    /// tile/grid live view.
    Sub,
}

impl StreamQuality {
    fn path_suffix(self) -> &'static str {
        match self {
            StreamQuality::Main => "",
            StreamQuality::Sub => "/sub",
        }
    }
}

// -- Helpers --

pub(crate) fn restream_path(camera_id: Uuid, quality: StreamQuality) -> String {
    format!("/{}{}", camera_id.as_simple(), quality.path_suffix())
}

/// Split "host:port" into ("host", "port"). Returns None for malformed input.
fn split_bind(bind: &str) -> Option<(String, String)> {
    let mut parts = bind.rsplitn(2, ':');
    let port = parts.next()?.to_owned();
    let host = parts.next()?.to_owned();
    Some((host, port))
}

/// Resolve the host and port clients should use. A configured public host or
/// port wins; otherwise a wildcard bind host (`0.0.0.0`/`::`) is replaced by
/// `detect_ip()` so the URL is routable on the LAN.
pub(crate) fn advertised_host_port(
    bind: &str,
    public_host: Option<&str>,
    public_port: Option<u16>,
    detect_ip: impl FnOnce() -> Option<String>,
) -> Option<(String, String)> {
    let (bind_host, bind_port) = split_bind(bind)?;
    let host = match public_host.filter(|h| !h.is_empty()) {
        Some(h) => h.to_owned(),
        None if bind_host == "0.0.0.0" || bind_host == "::" => detect_ip().unwrap_or(bind_host),
        None => bind_host,
    };
    let port = public_port.map_or(bind_port, |p| p.to_string());
    Some((host, port))
}

/// Detect the machine's primary outbound IP by "connecting" a UDP socket to a
/// public address (no packets are actually sent). Returns the local address the
/// OS selected, which is the IP that LAN clients should use to reach this host.
pub(crate) fn primary_ip() -> Option<String> {
    use std::net::UdpSocket;
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    let addr = sock.local_addr().ok()?;
    Some(addr.ip().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detected() -> Option<String> {
        Some("192.168.1.5".into())
    }

    #[test]
    fn wildcard_bind_uses_detected_ip() {
        assert_eq!(
            advertised_host_port("0.0.0.0:8554", None, None, detected),
            Some(("192.168.1.5".into(), "8554".into()))
        );
    }

    #[test]
    fn specific_bind_host_is_kept() {
        assert_eq!(
            advertised_host_port("10.0.0.2:8554", None, None, detected),
            Some(("10.0.0.2".into(), "8554".into()))
        );
    }

    #[test]
    fn public_host_and_port_override_bind() {
        assert_eq!(
            advertised_host_port("0.0.0.0:8554", Some("nvr.lan"), Some(18554), detected),
            Some(("nvr.lan".into(), "18554".into()))
        );
    }

    #[test]
    fn empty_public_host_falls_back() {
        assert_eq!(
            advertised_host_port("0.0.0.0:8554", Some(""), None, detected),
            Some(("192.168.1.5".into(), "8554".into()))
        );
    }
}
