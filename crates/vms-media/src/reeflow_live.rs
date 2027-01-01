//! WebRTC sessions on the reeflow engine: one UDP socket for every session,
//! a video transceiver per camera chosen over the `ctl` DataChannel, each
//! following its quality ladder from the sub stream up.

use std::collections::HashMap;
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
/// How often the primary LAN address is looked up again, when it is the one
/// announced. It is also looked up before each offer and ICE restart.
const ADDRESS_CHECK_EVERY: Duration = Duration::from_secs(5);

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
            max_sessions: 32,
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

/// How an ICE restart ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Restarted {
    /// The new answer SDP.
    Answer(String),
    /// No such session here, or it ended meanwhile.
    NotFound,
    /// The session is still being answered, or restarted already.
    InProgress,
    /// Not an ICE restart of this session's offer, or refused by the engine;
    /// the session stays on its old path.
    Refused(String),
    /// Failed for this reason; the session stays on its old path.
    Failed(String),
}

/// The m-lines and ICE username fragment of an answered session's offer, to
/// check an ICE restart against.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Shape {
    /// Each m-line's media kind and mid, in order.
    media: Vec<(String, String)>,
    ufrag: String,
}

impl Shape {
    /// `None` when an m-line has no mid or the offer has no ICE ufrag.
    fn of(sdp: &str) -> Option<Self> {
        let mut media: Vec<(String, String)> = Vec::new();
        let mut ufrag = None;
        for line in sdp.lines().map(|l| l.trim_end_matches('\r')) {
            if let Some(m) = line.strip_prefix("m=") {
                media.push((m.split(' ').next()?.to_owned(), String::new()));
            } else if let Some(mid) = line.strip_prefix("a=mid:") {
                media.last_mut()?.1 = mid.trim().to_owned();
            } else if let Some(u) = line.strip_prefix("a=ice-ufrag:") {
                ufrag.get_or_insert_with(|| u.trim().to_owned());
            }
        }
        if media.is_empty() || media.iter().any(|(_, mid)| mid.is_empty()) {
            return None;
        }
        Some(Self {
            media,
            ufrag: ufrag.filter(|u| !u.is_empty())?,
        })
    }
}

/// An answered session's signaling state.
#[derive(Debug, Default)]
struct Signal {
    /// Its current offer; `None` until the first answer.
    shape: Option<Shape>,
    restarting: bool,
}

/// Marks `session_id` as restarting, if `offer` is an ICE restart of its
/// current offer: the same m-lines and mids, a new ufrag.
fn begin_restart(
    sessions: &mut HashMap<String, Signal>,
    session_id: &str,
    offer: Option<&Shape>,
) -> Result<(), Restarted> {
    let signal = sessions.get_mut(session_id).ok_or(Restarted::NotFound)?;
    let current = match &signal.shape {
        Some(shape) if !signal.restarting => shape,
        _ => return Err(Restarted::InProgress),
    };
    let Some(offer) = offer else {
        return Err(Restarted::Refused(
            "the offer needs a mid on every m-line and ICE credentials".into(),
        ));
    };
    if offer.media != current.media {
        return Err(Restarted::Refused(
            "an ICE restart keeps the session's m-lines and mids".into(),
        ));
    }
    if offer.ufrag == current.ufrag {
        return Err(Restarted::Refused(
            "not an ICE restart: the ICE credentials are unchanged".into(),
        ));
    }
    signal.restarting = true;
    Ok(())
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
    ids: Arc<Mutex<HashMap<String, Signal>>>,
    viewers: Arc<Viewers>,
    access: Arc<dyn SessionAccess>,
    ended: Mutex<Option<mpsc::UnboundedReceiver<(String, String)>>>,
    /// Feeds `ended`, for sessions the backend revokes.
    revoked: mpsc::UnboundedSender<(String, String)>,
    /// Keeps the announced address on the primary LAN address, when no
    /// address is configured.
    follow: Option<Arc<Follower>>,
}

/// Finds the address to announce: the primary LAN address, outside tests.
type Detect = Box<dyn Fn() -> Option<IpAddr> + Send + Sync>;

/// Moves the server's host candidate to the primary LAN address when it
/// changes, for example with a new DHCP lease.
struct Follower {
    detect: Detect,
    port: u16,
    state: Mutex<Followed>,
}

#[derive(Default)]
struct Followed {
    /// What the server announces now; `None` while nothing was found.
    announced: Option<IpAddr>,
    /// The last address the server refused, logged once.
    refused: Option<IpAddr>,
}

impl Follower {
    fn new(detect: Detect, port: u16, announced: Option<IpAddr>) -> Self {
        Self {
            detect,
            port,
            state: Mutex::new(Followed {
                announced,
                refused: None,
            }),
        }
    }

    /// Announces the detected address if it changed. Running sessions keep
    /// their address until they restart ICE.
    fn check(&self, server: &WebRtc) {
        let Some(now) = (self.detect)() else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        if state.announced == Some(now) || state.refused == Some(now) {
            return;
        }
        let addr = SocketAddr::new(now, self.port).to_string();
        match server.set_announce(Some(&addr)) {
            Ok(()) => {
                tracing::info!(
                    from = ?state.announced,
                    to = %addr,
                    "The LAN address changed: new WebRTC sessions and ICE restarts get the new one"
                );
                state.announced = Some(now);
                state.refused = None;
            }
            Err(e) => {
                tracing::warn!(address = %addr, error = %e, "Cannot announce the new LAN address for WebRTC");
                state.refused = Some(now);
            }
        }
    }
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
        let ids: Arc<Mutex<HashMap<String, Signal>>> = Arc::default();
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
            if known.lock().unwrap().remove(session).is_some() {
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
            follow: None,
        })
    }

    /// Looks the address up again, if it is followed.
    fn follow_address(&self) {
        if let Some(follow) = &self.follow {
            follow.check(&self.server);
        }
    }

    /// Answers the offer of a new session; an id that is running already is
    /// refused (see [`Self::restart`]). `viewer` is who the session's token
    /// names, for the activity log.
    pub async fn offer(
        &self,
        session_id: &str,
        sdp: String,
        ice_servers: Vec<IceServer>,
        viewer: Option<Viewer>,
    ) -> Offered {
        let ice = engine_ice_servers(ice_servers);
        self.follow_address();
        let shape = Shape::of(&sdp);
        {
            // Known before the answer, so a session ending meanwhile is reported.
            let mut ids = self.ids.lock().unwrap();
            if ids.contains_key(session_id) {
                return Offered::Refused(
                    "invalid_offer".into(),
                    "the session is running already".into(),
                );
            }
            ids.insert(session_id.to_owned(), Signal::default());
        }
        let answered = match self.server.offer(session_id, &sdp, &ice, Lowest::Any) {
            Ok(pending) => pending.await,
            Err(e) => Some(Err(reeflow::OfferError {
                error: e,
                code: None,
            })),
        };
        let offered = match answered {
            Some(Ok(sdp)) => {
                if let Some(signal) = self.ids.lock().unwrap().get_mut(session_id) {
                    signal.shape = shape;
                }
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

    /// Restarts ICE on an answered session with the client's new offer and
    /// the session's new STUN and TURN servers. The session id, its `ctl`
    /// channel and what its mids play stay; media moves to the new path once
    /// ICE connects. A refused restart leaves the session as it was.
    pub async fn restart(
        &self,
        session_id: &str,
        sdp: String,
        ice_servers: Vec<IceServer>,
    ) -> Restarted {
        let shape = Shape::of(&sdp);
        if let Err(r) = begin_restart(&mut self.ids.lock().unwrap(), session_id, shape.as_ref()) {
            return r;
        }
        let ice = engine_ice_servers(ice_servers);
        self.follow_address();
        let answered = match self.server.offer(session_id, &sdp, &ice, Lowest::Any) {
            Ok(pending) => pending.await,
            Err(e) => Some(Err(reeflow::OfferError {
                error: e,
                code: None,
            })),
        };
        let mut ids = self.ids.lock().unwrap();
        let Some(signal) = ids.get_mut(session_id) else {
            return Restarted::NotFound;
        };
        signal.restarting = false;
        match answered {
            Some(Ok(answer)) => {
                signal.shape = shape;
                Restarted::Answer(answer)
            }
            Some(Err(e)) if e.code.is_some() => Restarted::Refused(e.error.message),
            Some(Err(e))
                if matches!(
                    e.error.kind,
                    reeflow::ErrorKind::NotFound | reeflow::ErrorKind::Closed
                ) =>
            {
                Restarted::NotFound
            }
            Some(Err(e)) => Restarted::Failed(e.error.to_string()),
            None => Restarted::NotFound,
        }
    }

    /// Whether `session_id` was answered here and hasn't ended.
    pub fn is_live(&self, session_id: &str) -> bool {
        self.ids.lock().unwrap().contains_key(session_id)
    }

    /// Adds a trickled candidate to the session.
    pub fn candidate(&self, session_id: &str, candidate: String) {
        if let Err(e) = self.server.candidate(session_id, &candidate) {
            tracing::debug!(session_id, error = %e, "Candidate not used");
        }
    }

    /// Closes the session; false if it wasn't answered here.
    pub async fn close(&self, session_id: &str) -> bool {
        let known = self.ids.lock().unwrap().remove(session_id).is_some();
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
        self.ids.lock().unwrap().keys().cloned().collect()
    }

    /// Sessions the server ended, as `(session id, reason)`, for
    /// `session_close`. Only the first call gets them.
    pub fn ended(&self) -> Option<mpsc::UnboundedReceiver<(String, String)>> {
        self.ended.lock().unwrap().take()
    }
}

fn engine_ice_servers(servers: Vec<IceServer>) -> Vec<reeflow::IceServer> {
    servers
        .into_iter()
        .map(|s| reeflow::IceServer {
            urls: s.urls,
            username: s.username,
            credential: s.credential,
        })
        .collect()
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
    let mut live = LiveSessions::start(media.engine(), webrtc, callbacks, viewers, access)
        .map_err(|e| {
            VmsError::Media(format!(
                "cannot bind the WebRTC server to {}: {e}",
                config.bind
            ))
        })?;
    let port = live.server.port().unwrap_or(0);
    tracing::info!(bind = %config.bind, port, announce = ?announce, "reeflow WebRTC server listening");
    tokio::spawn(sweep(Arc::downgrade(media), Arc::downgrade(&live.server)));
    if config.announce.is_empty() && config.bind.ip().is_unspecified() {
        let announced = announce
            .as_deref()
            .and_then(|a| a.parse::<SocketAddr>().ok())
            .map(|a| a.ip());
        let follower = Arc::new(Follower::new(Box::new(detect_primary), port, announced));
        live.follow = Some(follower.clone());
        tokio::spawn(follow_address(Arc::downgrade(&live.server), follower));
    }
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

fn detect_primary() -> Option<IpAddr> {
    primary_ip()?.parse().ok()
}

/// Checks the primary LAN address every few seconds while the server runs.
async fn follow_address(server: Weak<WebRtc>, follower: Arc<Follower>) {
    let mut every = tokio::time::interval(ADDRESS_CHECK_EVERY);
    every.tick().await;
    loop {
        every.tick().await;
        let Some(server) = server.upgrade() else {
            return;
        };
        follower.check(&server);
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
        offer_with_ufrag("vmst")
    }

    fn offer_with_ufrag(ufrag: &str) -> String {
        let fingerprint = (0..32)
            .map(|i| format!("{i:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        let media = |mid: u8, lines: &str| {
            format!(
                "c=IN IP4 0.0.0.0\r\na=ice-ufrag:{ufrag}\r\na=ice-pwd:0123456789abcdefghijklmn\r\n\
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

    fn live_on_loopback() -> LiveSessions {
        let engine = crate::engine::running().unwrap();
        let config = WebRtcConfig {
            bind: "127.0.0.1:0".into(),
            ..WebRtcConfig::default()
        };
        LiveSessions::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .unwrap()
    }

    #[test]
    fn an_offers_shape_is_its_mids_and_ufrag() {
        let shape = Shape::of(&browser_offer()).unwrap();
        assert_eq!(
            shape.media,
            [
                ("video".to_owned(), "0".to_owned()),
                ("application".to_owned(), "1".to_owned())
            ]
        );
        assert_eq!(shape.ufrag, "vmst");
        assert_eq!(Shape::of(&browser_offer().replace("a=mid:1\r\n", "")), None);
        assert_eq!(
            Shape::of(&browser_offer().replace("a=ice-ufrag:vmst\r\n", "")),
            None
        );
        assert_eq!(Shape::of("v=0\r\n"), None);
    }

    #[test]
    fn a_restart_needs_the_same_mids_a_new_ufrag_and_nothing_pending() {
        let first = Shape::of(&browser_offer()).unwrap();
        let next = Shape::of(&offer_with_ufrag("next")).unwrap();
        let mut sessions = HashMap::new();
        assert_eq!(
            begin_restart(&mut sessions, "s1", Some(&next)),
            Err(Restarted::NotFound)
        );
        sessions.insert("s1".to_owned(), Signal::default());
        assert_eq!(
            begin_restart(&mut sessions, "s1", Some(&next)),
            Err(Restarted::InProgress),
            "still being answered"
        );
        sessions.get_mut("s1").unwrap().shape = Some(first.clone());
        assert!(matches!(
            begin_restart(&mut sessions, "s1", Some(&first)),
            Err(Restarted::Refused(m)) if m.contains("unchanged")
        ));
        let mut fewer = next.clone();
        fewer.media.pop();
        assert!(matches!(
            begin_restart(&mut sessions, "s1", Some(&fewer)),
            Err(Restarted::Refused(m)) if m.contains("mids")
        ));
        let mut renamed = next.clone();
        renamed.media[0].1 = "7".into();
        assert!(matches!(
            begin_restart(&mut sessions, "s1", Some(&renamed)),
            Err(Restarted::Refused(_))
        ));
        assert!(matches!(
            begin_restart(&mut sessions, "s1", None),
            Err(Restarted::Refused(_))
        ));
        assert_eq!(begin_restart(&mut sessions, "s1", Some(&next)), Ok(()));
        assert_eq!(
            begin_restart(&mut sessions, "s1", Some(&next)),
            Err(Restarted::InProgress)
        );
    }

    #[tokio::test]
    async fn a_running_session_restarts_ice_and_keeps_its_id() {
        let live = live_on_loopback();
        let Offered::Answer(first) = live.offer("s1", browser_offer(), Vec::new(), None).await
        else {
            panic!("the offer was not answered");
        };
        assert!(matches!(
            live.offer("s1", offer_with_ufrag("next"), Vec::new(), None).await,
            Offered::Refused(code, _) if code == "invalid_offer"
        ));
        assert!(matches!(
            live.restart("s1", browser_offer(), Vec::new()).await,
            Restarted::Refused(_)
        ));
        let Restarted::Answer(second) = live
            .restart("s1", offer_with_ufrag("next"), Vec::new())
            .await
        else {
            panic!("the restart was not answered");
        };
        let ufrag = |sdp: &str| {
            sdp.lines()
                .find_map(|l| l.strip_prefix("a=ice-ufrag:").map(str::to_owned))
                .unwrap()
        };
        assert_ne!(ufrag(&first), ufrag(&second), "{second}");
        assert!(
            second.contains("a=mid:0") && second.contains("a=mid:1"),
            "{second}"
        );
        assert!(second.contains("typ host"), "{second}");
        assert!(live.is_live("s1"));
        assert_eq!(live.answered(), ["s1"]);
        // A second restart from the new offer works too.
        assert!(matches!(
            live.restart("s1", offer_with_ufrag("third"), Vec::new())
                .await,
            Restarted::Answer(_)
        ));
        assert_eq!(
            live.restart("s2", offer_with_ufrag("next"), Vec::new())
                .await,
            Restarted::NotFound
        );
        assert!(live.close("s1").await);
        assert_eq!(
            live.restart("s1", offer_with_ufrag("fourth"), Vec::new())
                .await,
            Restarted::NotFound
        );
    }

    #[tokio::test]
    async fn a_new_lan_address_is_announced_to_new_sessions_and_restarts() {
        let engine = crate::engine::running().unwrap();
        let config = WebRtcConfig {
            bind: "0.0.0.0:0".into(),
            announce: Some("10.1.1.1:0".into()),
            ..WebRtcConfig::default()
        };
        let mut live = LiveSessions::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .unwrap();
        let port = live.server.port().unwrap();
        let lan: Arc<Mutex<Option<IpAddr>>> =
            Arc::new(Mutex::new(Some("10.1.1.1".parse().unwrap())));
        let seen = lan.clone();
        live.follow = Some(Arc::new(Follower::new(
            Box::new(move || *seen.lock().unwrap()),
            port,
            Some("10.1.1.1".parse().unwrap()),
        )));
        let old = format!("10.1.1.1 {port}");
        let new = format!("10.2.2.2 {port}");

        let Offered::Answer(sdp) = live.offer("s1", browser_offer(), Vec::new(), None).await else {
            panic!("s1 was not answered");
        };
        assert!(sdp.contains(&old), "{sdp}");

        *lan.lock().unwrap() = Some("10.2.2.2".parse().unwrap());
        let Offered::Answer(sdp) = live.offer("s2", browser_offer(), Vec::new(), None).await else {
            panic!("s2 was not answered");
        };
        assert!(sdp.contains(&new) && !sdp.contains(&old), "{sdp}");
        let Restarted::Answer(sdp) = live
            .restart("s1", offer_with_ufrag("next"), Vec::new())
            .await
        else {
            panic!("s1 did not restart");
        };
        assert!(sdp.contains(&new), "{sdp}");

        // No address, or one the engine refuses, leaves the last one.
        *lan.lock().unwrap() = None;
        live.follow_address();
        *lan.lock().unwrap() = Some("0.0.0.0".parse().unwrap());
        live.follow_address();
        let Offered::Answer(sdp) = live.offer("s3", browser_offer(), Vec::new(), None).await else {
            panic!("s3 was not answered");
        };
        assert!(sdp.contains(&new), "{sdp}");
        let follow = live.follow.as_ref().unwrap();
        assert_eq!(
            follow.state.lock().unwrap().refused,
            Some("0.0.0.0".parse().unwrap())
        );
    }

    #[tokio::test]
    async fn a_server_started_without_an_address_announces_one_once_found() {
        let engine = crate::engine::running().unwrap();
        let config = WebRtcConfig {
            bind: "0.0.0.0:0".into(),
            ..WebRtcConfig::default()
        };
        let mut live = LiveSessions::start(
            engine,
            config,
            WebRtcHosts::default(),
            Viewers::unlogged(),
            Arc::new(AnySession),
        )
        .unwrap();
        let port = live.server.port().unwrap();
        live.follow = Some(Arc::new(Follower::new(
            Box::new(|| "10.3.3.3".parse().ok()),
            port,
            None,
        )));
        let Offered::Answer(sdp) = live.offer("s1", browser_offer(), Vec::new(), None).await else {
            panic!("s1 was not answered");
        };
        assert!(sdp.contains(&format!("10.3.3.3 {port}")), "{sdp}");
    }
}
