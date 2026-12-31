//! WebRTC sessions on the reeflow engine: one UDP socket for every session,
//! a video transceiver per camera chosen over the `ctl` DataChannel, each
//! following its quality ladder from the sub stream up.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use reeflow::{Lowest, Quality, WebRtc, WebRtcConfig, WebRtcHosts};
use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::VmsError;

use crate::reeflow_access::{
    AnySession, ChunkCatalog, LiveHosts, SessionAccess, TalkGate, Viewer, Viewers,
};
use crate::reeflow_media::ReeflowMedia;
use crate::restream::{primary_ip, StreamQuality};

/// How often streams opened for WebRTC are checked for viewers.
const SWEEP_EVERY: Duration = Duration::from_secs(5);
/// A stream opened for a session stays open at least this long, while the
/// session joins it.
const LIVE_GRACE: Duration = Duration::from_secs(10);

/// Settings of the reeflow WebRTC server.
#[derive(Debug, Clone)]
pub struct LiveConfig {
    /// UDP address for the media of every session.
    pub bind: SocketAddr,
    /// Addresses offered to clients as host candidates, each with the bound
    /// port. When empty, the bound address, or the primary LAN address if
    /// that is unspecified.
    pub announce: Vec<IpAddr>,
    pub max_sessions: usize,
    /// How long an answer waits for ICE gathering.
    pub gathering_limit: Duration,
}

impl Default for LiveConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 8556)),
            announce: Vec::new(),
            max_sessions: 16,
            gathering_limit: Duration::from_secs(2),
        }
    }
}

/// A STUN or TURN server of one session, as the Coordinator gives it.
#[derive(Debug, Clone, Default)]
pub struct IceServer {
    pub urls: Vec<String>,
    pub username: Option<String>,
    pub credential: Option<String>,
}

/// How an offer ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Offered {
    /// The answer SDP.
    Answer(String),
    /// Refused with this `session_error` code and message.
    Refused(String, String),
    /// Closed before it was answered (empty), or failed for this reason.
    Gone(String),
}

/// Takes a `ctl` request the engine doesn't handle: the session id and the
/// request's JSON text. It runs on an engine thread and must not block;
/// `true` means the host replies later with [`LiveSessions::ctl_send`].
pub type CtlRequest = Box<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// The running WebRTC server and the sessions answered on it, by the
/// Coordinator's session id.
pub struct LiveSessions {
    server: Arc<WebRtc>,
    ctl: Arc<OnceLock<CtlRequest>>,
    ids: Arc<Mutex<HashSet<String>>>,
    viewers: Arc<Viewers>,
    access: Arc<dyn SessionAccess>,
    ended: Mutex<Option<mpsc::UnboundedReceiver<(String, String)>>>,
    /// Feeds `ended`, for sessions the backend revokes.
    revoked: mpsc::UnboundedSender<(String, String)>,
}

impl LiveSessions {
    /// A server with no cameras, bound to `bind`; sessions that don't connect
    /// within `ice_timeout` end. For tests of the signaling.
    pub async fn without_cameras(bind: SocketAddr, ice_timeout: Duration) -> std::io::Result<Self> {
        let engine = crate::engine::running().map_err(std::io::Error::other)?;
        let config = WebRtcConfig {
            bind: bind.to_string(),
            ice_timeout,
            ..WebRtcConfig::default()
        };
        Self::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .map_err(std::io::Error::other)
    }

    fn start(
        engine: &reeflow::Engine,
        config: WebRtcConfig,
        mut hosts: WebRtcHosts,
        viewers: Arc<Viewers>,
        access: Arc<dyn SessionAccess>,
    ) -> Result<Self, reeflow::Error> {
        let ids: Arc<Mutex<HashSet<String>>> = Arc::default();
        let (tx, rx) = mpsc::unbounded_channel();
        let revoked = tx.clone();
        let (known, gone, access_gone) = (ids.clone(), viewers.clone(), access.clone());
        let ctl: Arc<OnceLock<CtlRequest>> = Arc::default();
        let handler = ctl.clone();
        hosts.ctl_request = Some(Box::new(move |session: &str, request: &str| {
            handler.get().is_some_and(|f| f(session, request))
        }));
        hosts.ended = Some(Box::new(move |session: &str, reason: &str| {
            gone.left(session);
            access_gone.left(session);
            if known.lock().unwrap().remove(session) {
                let _ = tx.send((session.to_owned(), reason.to_owned()));
            }
        }));
        let server = WebRtc::start(engine, config, hosts)?;
        Ok(Self {
            server: Arc::new(server),
            ctl,
            ids,
            viewers,
            access,
            ended: Mutex::new(Some(rx)),
            revoked,
        })
    }

    /// Answers an offer, or restarts ICE when the session is live already.
    /// `viewer` is who the session's token names, for the activity log.
    pub async fn offer(
        &self,
        session_id: &str,
        sdp: String,
        ice_servers: Vec<IceServer>,
        viewer: Option<Viewer>,
    ) -> Offered {
        let ice: Vec<reeflow::IceServer> = ice_servers
            .into_iter()
            .map(|s| reeflow::IceServer {
                urls: s.urls,
                username: s.username,
                credential: s.credential,
            })
            .collect();
        // Known before the answer, so a session ending meanwhile is reported.
        self.ids.lock().unwrap().insert(session_id.to_owned());
        let answered = match self.server.offer(session_id, &sdp, &ice, Lowest::Any) {
            Ok(pending) => pending.await,
            Err(e) => Some(Err(reeflow::OfferError {
                error: e,
                code: None,
            })),
        };
        let offered = match answered {
            Some(Ok(sdp)) => {
                self.viewers.joined(session_id, viewer);
                return Offered::Answer(sdp);
            }
            Some(Err(e)) => match e.code {
                Some(code) => Offered::Refused(code, e.error.message),
                None if e.error.kind == reeflow::ErrorKind::Closed => Offered::Gone(String::new()),
                None => Offered::Gone(e.error.to_string()),
            },
            None => Offered::Gone(String::new()),
        };
        self.ids.lock().unwrap().remove(session_id);
        offered
    }

    /// Adds a trickled candidate to the session.
    pub fn candidate(&self, session_id: &str, candidate: String) {
        if let Err(e) = self.server.candidate(session_id, &candidate) {
            tracing::debug!(session_id, error = %e, "Candidate not used");
        }
    }

    /// Closes the session; false if it wasn't answered here.
    pub async fn close(&self, session_id: &str) -> bool {
        let known = self.ids.lock().unwrap().remove(session_id);
        self.viewers.left(session_id);
        self.access.left(session_id);
        if let Err(e) = self.server.close(session_id) {
            tracing::debug!(session_id, error = %e, "Session close failed");
        }
        known
    }

    /// Closes an answered session the backend no longer allows, and reports
    /// it with `reason` like a session the server ended; false if it wasn't
    /// answered here.
    pub async fn revoke(&self, session_id: &str, reason: &str) -> bool {
        if !self.close(session_id).await {
            return false;
        }
        let _ = self
            .revoked
            .send((session_id.to_owned(), reason.to_owned()));
        true
    }

    /// Sets who takes the `ctl` requests the engine doesn't handle; until
    /// then they get `unsupported`. False if one was set already.
    pub fn on_ctl_request(&self, handler: CtlRequest) -> bool {
        self.ctl.set(handler).is_ok()
    }

    /// Sends `message` on the session's `ctl` channel: a reply to a request
    /// the handler took, or a notice with `"id":null`. False when it wasn't
    /// sent: over 16 KiB, or the session has no open channel.
    pub fn ctl_send(&self, session_id: &str, message: &str) -> bool {
        match self.server.ctl_send(session_id, message) {
            Ok(()) => true,
            Err(e) => {
                tracing::debug!(session_id, error = %e, "ctl message not sent");
                false
            }
        }
    }

    /// Sessions on the server, including those being set up.
    pub fn sessions(&self) -> usize {
        self.server.sessions().unwrap_or(0) as usize
    }

    /// The ids of the answered sessions.
    pub fn answered(&self) -> Vec<String> {
        self.ids.lock().unwrap().iter().cloned().collect()
    }

    /// Sessions the server ended, as `(session id, reason)`, for
    /// `session_close`. Only the first call gets them.
    pub fn ended(&self) -> Option<mpsc::UnboundedReceiver<(String, String)>> {
        self.ended.lock().unwrap().take()
    }
}

/// Starts the WebRTC server, and the task that closes streams no session
/// plays any more. Sessions play the Chunks in `catalog` and talk to
/// cameras as `hosts` allows.
pub(crate) async fn start(
    media: &Arc<ReeflowMedia>,
    config: LiveConfig,
    hosts: LiveHosts,
    catalog: Arc<ChunkCatalog>,
) -> Result<LiveSessions, VmsError> {
    let announce = announce_addrs(config.bind, &config.announce);
    let webrtc = WebRtcConfig {
        bind: config.bind.to_string(),
        announce: announce.clone(),
        max_sessions: u32::try_from(config.max_sessions).unwrap_or(u32::MAX),
        gathering_limit: config.gathering_limit,
        stills: true,
        ..WebRtcConfig::default()
    };
    let resolver = Arc::downgrade(media);
    let viewers = Viewers::new(hosts.audit);
    let access = hosts.access.clone();
    let (play, talk) = (
        hosts.access.clone(),
        Arc::new(TalkGate::new(hosts.access, viewers.clone())),
    );
    let (talk_events, play_events) = (talk.clone(), viewers.clone());
    let callbacks = WebRtcHosts {
        resolve: Some(Box::new(move |camera: &str, quality: Quality| {
            resolve(&resolver, camera, quality)
        })),
        play_permit: Some(Box::new(move |who, request| {
            crate::reeflow_access::play_permit(play.as_ref(), who, &request.camera)
        })),
        play_event: Some(Box::new(move |event| play_events.play_event(event))),
        catalog: Some(Box::new(move |camera: &str, from_us, to_us| {
            catalog.chunks(camera, from_us, to_us)
        })),
        talk_permit: Some(Box::new(move |who, camera: &str| talk.permit(who, camera))),
        talk_event: Some(Box::new(move |event| talk_events.event(event))),
        ended: None,
        live_event: None,
        ctl_request: None,
    };
    let live =
        LiveSessions::start(media.engine(), webrtc, callbacks, viewers, access).map_err(|e| {
            VmsError::Media(format!(
                "cannot bind the WebRTC server to {}: {e}",
                config.bind
            ))
        })?;
    let port = live.server.port().unwrap_or(0);
    tracing::info!(bind = %config.bind, port, announce = ?announce, "reeflow WebRTC server listening");
    tokio::spawn(sweep(Arc::downgrade(media), Arc::downgrade(&live.server)));
    Ok(live)
}

/// The stream of a camera, named by its id, at a quality.
fn resolve(
    media: &Weak<ReeflowMedia>,
    camera: &str,
    quality: Quality,
) -> Option<Arc<reeflow::Stream>> {
    let camera_id = camera.parse::<Uuid>().ok()?;
    let quality = match quality {
        Quality::Main => StreamQuality::Main,
        Quality::Sub => StreamQuality::Sub,
    };
    media.upgrade()?.live_stream(camera_id, quality)
}

async fn sweep(media: Weak<ReeflowMedia>, server: Weak<WebRtc>) {
    let mut every = tokio::time::interval(SWEEP_EVERY);
    loop {
        every.tick().await;
        let (Some(media), Some(server)) = (media.upgrade(), server.upgrade()) else {
            return;
        };
        let sessions = server.sessions().unwrap_or(1);
        drop(server);
        media.sweep_live(LIVE_GRACE, sessions).await;
    }
}

/// The engine's announce list, comma-separated: each of `ips` with the bound
/// port, else the primary LAN address when `bind` is unspecified. `None`
/// announces the bound address.
fn announce_addrs(bind: SocketAddr, ips: &[IpAddr]) -> Option<String> {
    let detected;
    let ips = if ips.is_empty() && bind.ip().is_unspecified() {
        detected = primary_ip().and_then(|ip| ip.parse::<IpAddr>().ok());
        detected.as_slice()
    } else {
        ips
    };
    let list: Vec<String> = ips
        .iter()
        .map(|ip| SocketAddr::new(*ip, bind.port()).to_string())
        .collect();
    (!list.is_empty()).then(|| list.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A browser's offer: one H.264 video transceiver to receive and the
    /// `ctl` DataChannel. No DTLS runs here, so any fingerprint does.
    fn browser_offer() -> String {
        let fingerprint = (0..32)
            .map(|i| format!("{i:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        let media = |mid: u8, lines: &str| {
            format!(
                "c=IN IP4 0.0.0.0\r\na=ice-ufrag:vmst\r\na=ice-pwd:0123456789abcdefghijklmn\r\n\
                 a=fingerprint:sha-256 {fingerprint}\r\na=setup:actpass\r\na=mid:{mid}\r\n{lines}"
            )
        };
        format!(
            "v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0 1\r\n\
             m=video 9 UDP/TLS/RTP/SAVPF 102\r\n{}m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n{}",
            media(
                0,
                "a=recvonly\r\na=rtcp-mux\r\na=rtpmap:102 H264/90000\r\n\
                 a=fmtp:102 packetization-mode=1;profile-level-id=42e01f\r\n"
            ),
            media(1, "a=sctp-port:5000\r\n"),
        )
    }

    #[tokio::test]
    async fn the_announced_address_is_the_host_candidate_of_answers() {
        let engine = crate::engine::running().unwrap();
        let config = WebRtcConfig {
            bind: "127.0.0.1:0".into(),
            announce: Some("10.9.8.7:40000".into()),
            ..WebRtcConfig::default()
        };
        let live = LiveSessions::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .unwrap();
        let Offered::Answer(sdp) = live.offer("s1", browser_offer(), Vec::new(), None).await else {
            panic!("the offer was not answered");
        };
        assert!(sdp.contains("10.9.8.7 40000"), "{sdp}");
        assert!(live.close("s1").await);
    }

    #[test]
    fn the_host_candidates_are_the_given_addresses_or_the_bound_one() {
        let bound: SocketAddr = "192.168.1.5:8556".parse().unwrap();
        assert_eq!(announce_addrs(bound, &[]), None);
        let given: Vec<IpAddr> = vec!["10.0.0.2".parse().unwrap(), "fd00::5".parse().unwrap()];
        assert_eq!(
            announce_addrs(bound, &given).as_deref(),
            Some("10.0.0.2:8556,[fd00::5]:8556")
        );
    }

    #[tokio::test]
    async fn every_announced_address_is_a_host_candidate() {
        let engine = crate::engine::running().unwrap();
        let config = WebRtcConfig {
            bind: "127.0.0.1:0".into(),
            announce: Some("10.9.8.7:40000,10.9.8.8:40000".into()),
            ..WebRtcConfig::default()
        };
        let live = LiveSessions::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .unwrap();
        let Offered::Answer(sdp) = live.offer("s1", browser_offer(), Vec::new(), None).await else {
            panic!("the offer was not answered");
        };
        assert!(sdp.contains("10.9.8.7 40000"), "{sdp}");
        assert!(sdp.contains("10.9.8.8 40000"), "{sdp}");
        assert!(live.close("s1").await);
    }
}
