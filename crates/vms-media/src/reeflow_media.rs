//! Cameras on the reeflow engine. Each camera stream (main or sub) is one
//! reeflow stream, which reeflow connects to at most once and shares with
//! everything that uses it. The stream stays open while something uses it.
//!
//! The stream is named by its restream path, which the RTSP server serves
//! only while a restream runs.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reeflow::{
    Engine, Feed, HoldState, Recording, RtspConfig, RtspServer, RtspTls, Stream, Tap, TapItem,
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;
use vms_core::VmsError;

use crate::camera_status::CameraStatuses;
use crate::motion::MotionMode;
use crate::reeflow_recording::{Codecs, Disk};
use crate::restream::{advertised_host_port, primary_ip, restream_path, StreamQuality};
use crate::ring_buffer::{RingBuffer, TimestampedFrame};

/// What a camera stream is open for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Use {
    Held,
    Restream,
    Recording,
    Motion,
    Thumbnails,
    /// WebRTC sessions may play it.
    Live,
}

/// Video a ring buffer tap may have waiting before reeflow drops up to the
/// next keyframe, the same as the recorder's own per-camera bound.
const RING_QUEUE_BYTES: u64 = 16 << 20;

/// What the frame-rate meter's tap may have waiting.
const METER_QUEUE_BYTES: u64 = 1 << 20;

/// What the stream facts tap may have waiting: room for one large keyframe.
const FACTS_QUEUE_BYTES: u64 = 8 << 20;

/// The codec and picture size of a camera stream, read from its first
/// keyframe each time it opens or its parameters change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamFactsEvent {
    pub camera_id: Uuid,
    pub quality: StreamQuality,
    /// `H264`, `H265` or `AV1`.
    pub codec: String,
    pub width: u32,
    pub height: u32,
}

/// What a probe of a camera URL saw on the first keyframe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeResult {
    pub codec: String,
    pub width: u32,
    pub height: u32,
    /// `true` when a stream a camera already had open answered.
    pub shared: bool,
}

/// Why a probe of a camera URL failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProbeError {
    /// No connection, a TLS failure, or no RTSP answer.
    Connect(String),
    /// The camera refused the credentials.
    Auth(String),
    /// The camera offers no video the engine can receive.
    NoVideo(String),
    /// Video in a codec other than H.264, H.265 or AV1.
    UnsupportedCodec(String),
    /// No keyframe arrived in time.
    Timeout,
    /// The engine couldn't open the URL.
    Engine(String),
}

impl ProbeError {
    /// Sorts the engine's reason for a dropped connection.
    fn from_down_reason(reason: &str) -> Self {
        let r = reason.to_ascii_lowercase();
        if r.starts_with("authentication failed") || r.contains("answered 401") {
            Self::Auth(reason.to_owned())
        } else if r.starts_with("unsupported stream") || r.contains("no video") {
            Self::NoVideo(reason.to_owned())
        } else {
            Self::Connect(reason.to_owned())
        }
    }
}

/// The SDK codec for a codec name the engine reports.
pub(crate) fn sdk_codec(name: &str) -> Option<reeflow::Codec> {
    match name.to_ascii_uppercase().as_str() {
        "H264" => Some(reeflow::Codec::H264),
        "H265" | "HEVC" => Some(reeflow::Codec::H265),
        "AV1" => Some(reeflow::Codec::Av1),
        _ => None,
    }
}

/// A held stream's camera connection, from its hold's last state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Link {
    Connecting,
    Live,
    Down,
}

/// One open camera stream.
struct Open {
    url: String,
    stream: Arc<Stream>,
    uses: HashSet<Use>,
    /// Keeps the camera connected while a use other than [`Use::Live`]
    /// needs it; live viewers keep it connected themselves.
    hold: Option<reeflow::Hold>,
    /// Measures the main stream's frame rate and bitrate while it is held.
    meter: Option<Tap>,
    /// Reads codec and size from keyframes while the stream is held.
    facts: Option<Tap>,
    /// The codec of the stream's video, once it sent some.
    codec: watch::Sender<Option<String>>,
    /// Where the held stream's camera connection is now.
    link: watch::Sender<Link>,
    recorder: Option<Recording>,
    ring: Option<Tap>,
    motion: Option<Analysis>,
    thumbnails: Option<Analysis>,
    /// When a WebRTC session last asked for the stream.
    live_asked: Option<Instant>,
}

/// Motion detection or thumbnails decoding one camera stream.
struct Analysis {
    _feed: Feed,
    /// The motion mode it runs in; `None` for thumbnails.
    mode: Option<MotionMode>,
}

/// Settings of the reeflow side of [`crate::MediaManager`].
pub(crate) struct ReeflowSettings {
    pub rtsp_bind: String,
    pub public_host: Option<String>,
    pub public_port: Option<u16>,
    pub stall_timeout: Duration,
    pub recording_dir: std::path::PathBuf,
    pub chunk_duration: Duration,
    /// Digest credentials RTSP viewers need; none asked when `None`.
    pub credentials: Option<crate::RestreamCredentials>,
    pub trusted_proxies: std::sync::Arc<vms_core::net::TrustedProxies>,
    pub restream_networks: std::sync::Arc<vms_core::net::Networks>,
    /// Also take Digest viewers that send no `qop` (RFC 2069).
    pub digest_rfc2069: bool,
    pub tls: Option<crate::RestreamTls>,
}

pub(crate) struct ReeflowMedia {
    engine: &'static Engine,
    /// The runtime the manager was started on, for blocking file writes.
    rt: tokio::runtime::Handle,
    rtsp: RtspServer,
    rtsp_addr: SocketAddr,
    public_host: Option<String>,
    public_port: Option<u16>,
    /// `rtsps` when the restream serves TLS, else `rtsp`.
    scheme: &'static str,
    stall_timeout: Duration,
    open: Mutex<HashMap<(Uuid, StreamQuality), Open>>,
    /// Main and sub URLs of each camera that has an open stream.
    urls: Mutex<HashMap<Uuid, (String, Option<String>)>>,
    live_tx: mpsc::UnboundedSender<Uuid>,
    facts_tx: mpsc::UnboundedSender<StreamFactsEvent>,
    /// Each camera's main stream codec, which its Chunks carry.
    codecs: Codecs,
    disk: Disk,
    event_tx: mpsc::UnboundedSender<vms_core::event::Event>,
    /// Restream paths the RTSP server serves now.
    served: Arc<Mutex<HashSet<String>>>,
    /// How each camera's main stream is doing.
    pub(crate) statuses: Arc<CameraStatuses>,
}

impl ReeflowMedia {
    /// Starts the recorder and the RTSP server on `settings.rtsp_bind`. Must
    /// be called on a Tokio runtime.
    pub(crate) fn start(
        engine: &'static Engine,
        settings: ReeflowSettings,
        live_tx: mpsc::UnboundedSender<Uuid>,
        facts_tx: mpsc::UnboundedSender<StreamFactsEvent>,
        chunk_tx: mpsc::UnboundedSender<vms_core::RecordingChunkEvent>,
        event_tx: mpsc::UnboundedSender<vms_core::event::Event>,
    ) -> Result<Self, VmsError> {
        let rt = tokio::runtime::Handle::try_current()
            .map_err(|e| VmsError::Media(format!("the media manager needs a runtime: {e}")))?;
        let codecs = Codecs::default();
        let disk = Disk::start(
            engine,
            &settings.recording_dir,
            settings.chunk_duration,
            codecs.clone(),
            chunk_tx,
        )
        .map_err(|e| {
            VmsError::Media(format!(
                "cannot record to {}: {e}",
                settings.recording_dir.display()
            ))
        })?;
        let mut bind: SocketAddr = settings.rtsp_bind.parse().map_err(|e| {
            VmsError::Media(format!(
                "the RTSP bind address {} is not ip:port: {e}",
                settings.rtsp_bind
            ))
        })?;
        let served = Arc::new(Mutex::new(HashSet::new()));
        let rtsp = RtspServer::serve(
            engine,
            RtspConfig {
                bind: settings.rtsp_bind.clone(),
                // The SDK's default is its own self-signed certificate; the
                // restream serves the API's, or plain RTSP when told to.
                tls: match &settings.tls {
                    Some(t) => RtspTls::Pem {
                        cert: t.cert_pem.clone(),
                        key: t.key_pem.clone(),
                    },
                    None => RtspTls::Plain,
                },
                ..RtspConfig::default()
            },
            crate::reeflow_restream::hosts(
                crate::reeflow_restream::Viewers {
                    credentials: settings.credentials.clone(),
                    digest_rfc2069: settings.digest_rfc2069,
                    proxies: settings.trusted_proxies.clone(),
                    networks: settings.restream_networks.clone(),
                    allow_outside: settings.tls.as_ref().is_some_and(|t| t.allow_outside),
                },
                served.clone(),
            ),
        )
        .map_err(|e| {
            VmsError::Media(format!(
                "cannot bind the reeflow RTSP server to {}: {e}",
                settings.rtsp_bind
            ))
        })?;
        bind.set_port(rtsp.port().map_err(|e| VmsError::Media(e.to_string()))?);
        if let Some(t) = &settings.tls {
            let served = rtsp
                .fingerprint()
                .map_err(|e| VmsError::Media(e.to_string()))?;
            if !served.eq_ignore_ascii_case(&t.fingerprint_sha256) {
                return Err(VmsError::Media(format!(
                    "the RTSPS restream serves certificate {served}, not the API's {}",
                    t.fingerprint_sha256
                )));
            }
        }
        tracing::info!(
            bind = %bind,
            digest = settings.credentials.is_some(),
            rtsps = settings.tls.is_some(),
            "reeflow RTSP restream server listening for LAN viewers"
        );
        Ok(Self {
            engine,
            rt,
            rtsp,
            rtsp_addr: bind,
            public_host: settings.public_host,
            public_port: settings.public_port,
            scheme: if settings.tls.is_some() {
                "rtsps"
            } else {
                "rtsp"
            },
            stall_timeout: settings.stall_timeout,
            open: Mutex::new(HashMap::new()),
            urls: Mutex::new(HashMap::new()),
            live_tx,
            facts_tx,
            codecs,
            disk,
            event_tx,
            served,
            statuses: Arc::default(),
        })
    }

    pub(crate) fn rtsp_addr(&self) -> SocketAddr {
        self.rtsp_addr
    }

    pub(crate) fn engine(&self) -> &'static Engine {
        self.engine
    }

    /// Opens the camera stream for `what`, or adds `what` to its uses.
    /// `url` is only used when the stream isn't open yet.
    pub(crate) fn open(&self, camera_id: Uuid, quality: StreamQuality, url: &str, what: Use) {
        let mut open = self.open.lock().unwrap();
        if let Some(o) = open.get_mut(&(camera_id, quality)) {
            o.uses.insert(what);
            self.sync_hold(camera_id, quality, o);
            return;
        }
        let name = path_name(camera_id, quality);
        let source = source_url(url, quality);
        let stream = match Stream::open(self.engine, Some(&name), &[source.as_str()]) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(camera_id = %camera_id, ?quality, error = %e, "reeflow can't serve the stream by name");
                match Stream::open(self.engine, None, &[source.as_str()]) {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!(camera_id = %camera_id, ?quality, error = %e, "reeflow can't open the stream");
                        if quality == StreamQuality::Main {
                            self.statuses
                                .error(camera_id, &e.to_string(), chrono::Utc::now());
                        }
                        return;
                    }
                }
            }
        };
        let mut o = Open {
            url: url.to_owned(),
            stream: Arc::new(stream),
            uses: HashSet::from([what]),
            hold: None,
            meter: None,
            facts: None,
            codec: watch::Sender::new(None),
            link: watch::Sender::new(Link::Connecting),
            recorder: None,
            ring: None,
            motion: None,
            thumbnails: None,
            live_asked: None,
        };
        self.sync_hold(camera_id, quality, &mut o);
        open.insert((camera_id, quality), o);
        tracing::info!(camera_id = %camera_id, ?quality, "reeflow stream opened");
    }

    /// Holds the stream while a use other than [`Use::Live`] needs it, and
    /// lets go once only live viewers are left.
    fn sync_hold(&self, camera_id: Uuid, quality: StreamQuality, o: &mut Open) {
        let wanted = o.uses.iter().any(|u| *u != Use::Live);
        if !wanted {
            o.facts = None;
            if o.hold.take().is_some() && quality == StreamQuality::Main {
                o.meter = None;
                self.statuses.drop_meter(camera_id);
                self.statuses.closed(camera_id);
            }
            return;
        }
        if o.hold.is_some() {
            return;
        }
        let codec = o.codec.clone();
        let link = o.link.clone();
        let codecs = (quality == StreamQuality::Main).then(|| self.codecs.clone());
        let live_tx = (quality == StreamQuality::Main).then(|| self.live_tx.clone());
        let reported = AtomicBool::new(false);
        let statuses = (quality == StreamQuality::Main).then(|| self.statuses.clone());
        let hold = o.stream.hold(self.stall_timeout, move |state| match state {
            HoldState::Live { codec: name } => {
                if let Some(s) = &statuses {
                    s.live(camera_id);
                }
                codec.send_replace(Some(name.clone()));
                link.send_replace(Link::Live);
                if let Some(codecs) = &codecs {
                    codecs.lock().unwrap().insert(camera_id, name);
                }
                if !reported.swap(true, Ordering::Relaxed) {
                    if let Some(tx) = &live_tx {
                        let _ = tx.send(camera_id);
                    }
                    tracing::info!(camera_id = %camera_id, ?quality, "Camera stream live on reeflow");
                }
            }
            HoldState::Down { reason } => {
                link.send_replace(Link::Down);
                if let Some(s) = &statuses {
                    s.down(camera_id, &reason, chrono::Utc::now());
                }
                tracing::warn!(camera_id = %camera_id, ?quality, reason, "Camera stream not available");
            }
            HoldState::Connecting => {
                link.send_replace(Link::Connecting);
            }
        });
        if quality == StreamQuality::Main {
            o.meter = self.meter(camera_id, &o.stream);
        }
        o.facts = self.facts_tap(camera_id, quality, &o.stream);
        match hold {
            Ok(h) => o.hold = Some(h),
            Err(e) => {
                tracing::error!(camera_id = %camera_id, ?quality, error = %e, "reeflow can't hold the stream")
            }
        }
    }

    /// A tap that counts the stream's frames and bytes. Its queue is small:
    /// counting is quick, and a dropped unit only lowers the measured rate.
    fn meter(&self, camera_id: Uuid, stream: &Stream) -> Option<Tap> {
        let meter = self.statuses.meter(camera_id);
        stream
            .tap(METER_QUEUE_BYTES, move |item| {
                if let TapItem::Frame(frame) = item {
                    meter.frame(frame.data.len());
                }
            })
            .inspect_err(|e| {
                tracing::warn!(camera_id = %camera_id, error = %e, "reeflow can't measure the stream")
            })
            .ok()
    }

    /// Opens `url` (credentials in it), waits up to `timeout` for a keyframe
    /// and returns its codec and size. A stream a camera has open with the
    /// same URL answers instead, so the camera gets no extra session.
    pub(crate) async fn probe(
        &self,
        url: &str,
        timeout: Duration,
    ) -> Result<ProbeResult, ProbeError> {
        type Answer = Result<(String, u32, u32), ProbeError>;
        let shared = {
            let open = self.open.lock().unwrap();
            open.values()
                .find(|o| o.url == url)
                .map(|o| o.stream.clone())
        };
        let is_shared = shared.is_some();
        let stream = match shared {
            Some(s) => s,
            None => Arc::new(
                Stream::open(self.engine, None, &[url])
                    .map_err(|e| ProbeError::Engine(e.to_string()))?,
            ),
        };
        let (tx, rx) = tokio::sync::oneshot::channel::<Answer>();
        let tx = Arc::new(Mutex::new(Some(tx)));
        let answer = {
            let tx = tx.clone();
            move |a: Answer| {
                if let Some(tx) = tx.lock().unwrap().take() {
                    let _ = tx.send(a);
                }
            }
        };
        let on_frame = answer.clone();
        let tap = stream
            .tap(FACTS_QUEUE_BYTES, move |item| {
                let TapItem::Frame(frame) = item else { return };
                if !frame.keyframe {
                    return;
                }
                let Some(codec) = sdk_codec(frame.codec) else {
                    on_frame(Err(ProbeError::UnsupportedCodec(frame.codec.to_owned())));
                    return;
                };
                if let Ok((w, h)) = reeflow::video_size(codec, frame.data) {
                    on_frame(Ok((frame.codec.to_ascii_uppercase(), w, h)));
                }
            })
            .map_err(|e| ProbeError::Engine(e.to_string()))?;
        // A fresh stream also reports why it can't connect; a shared one is
        // already connected.
        let hold = if is_shared {
            None
        } else {
            let on_state = answer.clone();
            let hold = stream
                .hold(timeout, move |state| match state {
                    HoldState::Down { reason } => {
                        on_state(Err(ProbeError::from_down_reason(&reason)))
                    }
                    HoldState::Live { codec } if sdk_codec(&codec).is_none() => {
                        on_state(Err(ProbeError::UnsupportedCodec(codec)))
                    }
                    _ => {}
                })
                .map_err(|e| ProbeError::Engine(e.to_string()))?;
            Some(hold)
        };
        let result = tokio::time::timeout(timeout, rx).await;
        drop(tap);
        drop(hold);
        drop(stream);
        match result {
            Ok(Ok(Ok((codec, width, height)))) => Ok(ProbeResult {
                codec,
                width,
                height,
                shared: is_shared,
            }),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(_)) | Err(_) => Err(ProbeError::Timeout),
        }
    }

    /// A tap that reports the codec and size of the first keyframe, and again
    /// after the camera redials or changes its parameters.
    fn facts_tap(&self, camera_id: Uuid, quality: StreamQuality, stream: &Stream) -> Option<Tap> {
        let tx = self.facts_tx.clone();
        let reported = AtomicBool::new(false);
        stream
            .tap(FACTS_QUEUE_BYTES, move |item| match item {
                TapItem::Frame(frame) if frame.keyframe && !reported.load(Ordering::Relaxed) => {
                    let Some(codec) = sdk_codec(frame.codec) else {
                        return;
                    };
                    if let Ok((width, height)) = reeflow::video_size(codec, frame.data) {
                        reported.store(true, Ordering::Relaxed);
                        let _ = tx.send(StreamFactsEvent {
                            camera_id,
                            quality,
                            codec: frame.codec.to_ascii_uppercase(),
                            width,
                            height,
                        });
                    }
                }
                TapItem::Params | TapItem::Redial => reported.store(false, Ordering::Relaxed),
                _ => {}
            })
            .inspect_err(|e| {
                tracing::warn!(camera_id = %camera_id, ?quality, error = %e, "reeflow can't read the stream's size")
            })
            .ok()
    }

    /// Removes `what` from the camera stream's uses, and closes the stream
    /// when it has none left.
    pub(crate) async fn release(&self, camera_id: Uuid, quality: StreamQuality, what: Use) {
        let closed = {
            let mut open = self.open.lock().unwrap();
            let Some(o) = open.get_mut(&(camera_id, quality)) else {
                return;
            };
            o.uses.remove(&what);
            if what == Use::Restream {
                self.unpublish(camera_id, quality);
            }
            if o.uses.is_empty() {
                open.remove(&(camera_id, quality))
            } else {
                self.sync_hold(camera_id, quality, o);
                None
            }
        };
        if let Some(o) = closed {
            self.close(camera_id, quality, o).await;
        }
    }

    /// Closes the stream, ending every viewer that still reads it.
    async fn close(&self, camera_id: Uuid, quality: StreamQuality, mut o: Open) {
        if let Some(r) = o.recorder.take() {
            self.disk.stop(camera_id, r).await;
        }
        o.ring = None;
        o.motion = None;
        o.thumbnails = None;
        self.unpublish(camera_id, quality);
        o.hold = None;
        o.meter = None;
        o.facts = None;
        if quality == StreamQuality::Main {
            self.statuses.drop_meter(camera_id);
            self.codecs.lock().unwrap().remove(&camera_id);
            self.statuses.closed(camera_id);
        }
        drop(o);
        tracing::info!(camera_id = %camera_id, ?quality, "reeflow stream closed");
    }

    /// Records the camera's main stream, opening it if needed. No-op while
    /// it records.
    pub(crate) fn start_recording(&self, camera_id: Uuid, url: &str) {
        self.open(camera_id, StreamQuality::Main, url, Use::Recording);
        let mut open = self.open.lock().unwrap();
        let Some(o) = open.get_mut(&(camera_id, StreamQuality::Main)) else {
            return;
        };
        if o.recorder.is_some() {
            return;
        }
        match self.disk.record(camera_id, &o.stream) {
            Ok(r) => {
                o.recorder = Some(r);
                tracing::info!(camera_id = %camera_id, "Recording started on reeflow");
            }
            Err(e) => tracing::error!(camera_id = %camera_id, error = %e, "reeflow can't record"),
        }
    }

    /// Stops recording, waits for the last chunk to close, and closes the
    /// main stream if nothing else uses it.
    pub(crate) async fn stop_recording(&self, camera_id: Uuid) {
        let taken = self
            .open
            .lock()
            .unwrap()
            .get_mut(&(camera_id, StreamQuality::Main))
            .and_then(|o| o.recorder.take());
        if let Some(r) = taken {
            self.disk.stop(camera_id, r).await;
            tracing::info!(camera_id = %camera_id, "Recording stopped on reeflow");
        }
        self.release(camera_id, StreamQuality::Main, Use::Recording)
            .await;
    }

    /// Feeds the main stream's video into `ring_buffer`, replacing any feed
    /// already there. The camera must be running.
    pub(crate) fn attach_ring_buffer(
        &self,
        camera_id: Uuid,
        ring_buffer: Arc<Mutex<RingBuffer>>,
    ) -> Result<(), VmsError> {
        let mut open = self.open.lock().unwrap();
        let o = open
            .get_mut(&(camera_id, StreamQuality::Main))
            .ok_or_else(|| {
                VmsError::Media(format!(
                    "camera {camera_id} is not running, cannot attach ring buffer"
                ))
            })?;
        let tap = o
            .stream
            .tap(RING_QUEUE_BYTES, feed_ring(camera_id, ring_buffer))
            .map_err(|e| VmsError::Media(format!("cannot tap camera {camera_id}: {e}")))?;
        o.ring = Some(tap);
        Ok(())
    }

    /// Stops feeding the camera's ring buffer. No-op without one.
    pub(crate) fn detach_ring_buffer(&self, camera_id: Uuid) {
        let taken = self
            .open
            .lock()
            .unwrap()
            .get_mut(&(camera_id, StreamQuality::Main))
            .and_then(|o| o.ring.take());
        drop(taken);
    }

    /// Runs motion detection in `motion`'s mode and thumbnails into `thumbnails`
    /// (folder and interval), or stops them when `None`. They decode the sub
    /// stream when the camera has one, else the main stream.
    pub(crate) async fn reconcile_analytics(
        &self,
        camera_id: Uuid,
        motion: Option<MotionMode>,
        thumbnails: Option<(std::path::PathBuf, Duration)>,
    ) {
        // Stop what is no longer wanted, or runs in another mode.
        let mut stopped = Vec::new();
        {
            let mut open = self.open.lock().unwrap();
            for q in [StreamQuality::Main, StreamQuality::Sub] {
                let Some(o) = open.get_mut(&(camera_id, q)) else {
                    continue;
                };
                if o.motion
                    .as_ref()
                    .is_some_and(|a| motion.is_none() || a.mode != motion)
                {
                    stopped.push((q, o.motion.take(), Use::Motion));
                }
                if o.thumbnails.is_some() && thumbnails.is_none() {
                    stopped.push((q, o.thumbnails.take(), Use::Thumbnails));
                }
            }
        }
        for (q, analysis, what) in stopped {
            drop(analysis);
            self.release(camera_id, q, what).await;
        }
        if let Some(mode) = motion {
            let event_tx = self.event_tx.clone();
            self.start_analysis(camera_id, Use::Motion, Some(mode), move |stream| {
                crate::reeflow_analytics::run_motion(stream, camera_id, mode, event_tx)
            });
        }
        if let Some((dir, interval)) = thumbnails {
            let rt = self.rt.clone();
            self.start_analysis(camera_id, Use::Thumbnails, None, move |stream| {
                crate::reeflow_analytics::run_thumbnails(stream, camera_id, dir, interval, rt)
            });
        }
    }

    /// Starts one analysis on the camera's analytics stream, unless it runs.
    fn start_analysis(
        &self,
        camera_id: Uuid,
        what: Use,
        mode: Option<MotionMode>,
        run: impl FnOnce(&Stream) -> Result<Feed, reeflow::Error>,
    ) {
        let running = {
            let open = self.open.lock().unwrap();
            [StreamQuality::Main, StreamQuality::Sub].iter().any(|q| {
                open.get(&(camera_id, *q)).is_some_and(|o| match what {
                    Use::Motion => o.motion.is_some(),
                    _ => o.thumbnails.is_some(),
                })
            })
        };
        if running {
            return;
        }
        let Some((main, sub)) = self.urls.lock().unwrap().get(&camera_id).cloned() else {
            return;
        };
        let (quality, url) = match sub {
            Some(sub) => (StreamQuality::Sub, sub),
            None => (StreamQuality::Main, main),
        };
        self.open(camera_id, quality, &url, what);
        let mut open = self.open.lock().unwrap();
        let Some(o) = open.get_mut(&(camera_id, quality)) else {
            return;
        };
        let feed = match run(&o.stream) {
            Ok(f) => f,
            Err(e) => {
                tracing::error!(camera_id = %camera_id, ?what, error = %e, "reeflow can't decode the stream");
                return;
            }
        };
        let analysis = Analysis { _feed: feed, mode };
        match what {
            Use::Motion => o.motion = Some(analysis),
            _ => o.thumbnails = Some(analysis),
        }
        tracing::info!(camera_id = %camera_id, ?what, ?quality, "Analytics started on reeflow");
    }

    /// Whether motion detection runs for the camera, and in which mode.
    pub(crate) fn motion_mode(&self, camera_id: Uuid) -> Option<MotionMode> {
        let open = self.open.lock().unwrap();
        [StreamQuality::Main, StreamQuality::Sub]
            .iter()
            .find_map(|q| open.get(&(camera_id, *q))?.motion.as_ref()?.mode)
    }

    /// A still of the camera's main stream, which must be open.
    pub(crate) async fn capture_snapshot(
        &self,
        camera_id: Uuid,
        png: bool,
        quality: u8,
    ) -> Result<Vec<u8>, VmsError> {
        let stream = self
            .open
            .lock()
            .unwrap()
            .get(&(camera_id, StreamQuality::Main))
            .map(|o| o.stream.clone())
            .ok_or_else(|| VmsError::Media(format!("camera {camera_id} is not running")))?;
        crate::reeflow_analytics::snapshot(&stream, png, quality).await
    }

    /// The camera stream for a WebRTC session, opened for [`Use::Live`] from
    /// the camera's URLs if needed. `None` for an unknown camera, or a sub
    /// stream the camera doesn't have.
    pub(crate) fn live_stream(
        &self,
        camera_id: Uuid,
        quality: StreamQuality,
    ) -> Option<Arc<Stream>> {
        let url = {
            let urls = self.urls.lock().unwrap();
            let (main, sub) = urls.get(&camera_id)?;
            match quality {
                StreamQuality::Main => main.clone(),
                StreamQuality::Sub => sub.clone()?,
            }
        };
        self.open(camera_id, quality, &url, Use::Live);
        let mut open = self.open.lock().unwrap();
        let o = open.get_mut(&(camera_id, quality))?;
        o.live_asked = Some(Instant::now());
        Some(o.stream.clone())
    }

    /// Releases [`Use::Live`] from the streams no session asked for within
    /// `grace`, while no WebRTC session runs (`sessions`). A stream open only
    /// for live isn't dialed without viewers, so keeping it costs nothing.
    pub(crate) async fn sweep_live(&self, grace: Duration, sessions: u32) {
        if sessions > 0 {
            return;
        }
        let idle: Vec<_> = {
            let open = self.open.lock().unwrap();
            open.iter()
                .filter(|(_, o)| o.uses.contains(&Use::Live))
                .filter(|(_, o)| o.live_asked.is_none_or(|t| t.elapsed() >= grace))
                .map(|(key, _)| *key)
                .collect()
        };
        for (camera_id, quality) in idle {
            self.release(camera_id, quality, Use::Live).await;
        }
    }

    pub(crate) fn is_recording(&self, camera_id: Uuid) -> bool {
        self.open
            .lock()
            .unwrap()
            .get(&(camera_id, StreamQuality::Main))
            .is_some_and(|o| o.recorder.is_some())
    }

    pub(crate) fn uses(&self, camera_id: Uuid, quality: StreamQuality, what: Use) -> bool {
        self.open
            .lock()
            .unwrap()
            .get(&(camera_id, quality))
            .is_some_and(|o| o.uses.contains(&what))
    }

    pub(crate) fn is_open(&self, camera_id: Uuid, quality: StreamQuality) -> bool {
        self.open
            .lock()
            .unwrap()
            .contains_key(&(camera_id, quality))
    }

    /// Where the held stream's camera connection is; `None` when not open.
    pub(crate) fn link(&self, camera_id: Uuid, quality: StreamQuality) -> Option<Link> {
        self.open
            .lock()
            .unwrap()
            .get(&(camera_id, quality))
            .map(|o| *o.link.borrow())
    }

    /// The codec of a stream that already sent video.
    pub(crate) fn current_codec(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        self.open
            .lock()
            .unwrap()
            .get(&(camera_id, quality))
            .and_then(|o| o.codec.borrow().clone())
    }

    /// Serves the open stream to RTSP viewers at its restream path.
    pub(crate) fn publish(&self, camera_id: Uuid, quality: StreamQuality) -> Result<(), VmsError> {
        if !self.is_open(camera_id, quality) {
            return Err(VmsError::Media(format!(
                "camera {camera_id} {quality:?} is not open"
            )));
        }
        self.served
            .lock()
            .unwrap()
            .insert(path_name(camera_id, quality));
        Ok(())
    }

    /// Stops serving the restream path and ends its RTSP viewers; WebRTC
    /// sessions on the stream go on.
    fn unpublish(&self, camera_id: Uuid, quality: StreamQuality) {
        let path = path_name(camera_id, quality);
        if self.served.lock().unwrap().remove(&path) {
            let ended = self.rtsp.close_path(&path).unwrap_or(0);
            tracing::debug!(camera_id = %camera_id, ?quality, ended, "Restream path closed");
        }
    }

    pub(crate) fn restream_url(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        if !self.uses(camera_id, quality, Use::Restream) {
            return None;
        }
        let (host, port) = advertised_host_port(
            &self.rtsp_addr.to_string(),
            self.public_host.as_deref(),
            self.public_port,
            primary_ip,
        )?;
        Some(format!(
            "{}://{host}:{port}{}",
            self.scheme,
            restream_path(camera_id, quality)
        ))
    }

    /// Forgets the camera's URLs unless one of its streams is open.
    pub(crate) fn forget_urls(&self, camera_id: Uuid) {
        let open = self.open.lock().unwrap();
        if !open.keys().any(|(id, _)| *id == camera_id) {
            self.urls.lock().unwrap().remove(&camera_id);
        }
    }

    /// Remembers the camera's URLs. An open stream whose URL changed
    /// reconnects to the new one at once; a sub stream the camera no longer
    /// has closes.
    pub(crate) async fn set_urls(&self, camera_id: Uuid, main: &str, sub: Option<&str>) {
        self.urls
            .lock()
            .unwrap()
            .insert(camera_id, (main.to_owned(), sub.map(str::to_owned)));
        let sub_closed = {
            let mut open = self.open.lock().unwrap();
            for (quality, url) in [(StreamQuality::Main, Some(main)), (StreamQuality::Sub, sub)] {
                let Some(url) = url else { continue };
                let Some(o) = open.get_mut(&(camera_id, quality)) else {
                    continue;
                };
                if o.url != url {
                    o.url = url.to_owned();
                    let moved = o
                        .stream
                        .set_source(&source_url(url, quality))
                        .and_then(|()| o.stream.restart());
                    if let Err(e) = moved {
                        tracing::warn!(camera_id = %camera_id, ?quality, error = %e, "reeflow can't use the new stream URL");
                    }
                    tracing::info!(camera_id = %camera_id, ?quality, "Stream URL changed, reconnecting");
                }
            }
            if sub.is_none() {
                open.remove(&(camera_id, StreamQuality::Sub))
            } else {
                None
            }
        };
        if let Some(o) = sub_closed {
            self.close(camera_id, StreamQuality::Sub, o).await;
        }
    }

    /// The main URL kept for the camera, open or not.
    pub(crate) fn known_main_url(&self, camera_id: Uuid) -> Option<String> {
        self.urls
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(|(main, _)| main.clone())
    }

    pub(crate) fn main_url(&self, camera_id: Uuid) -> Option<String> {
        self.open
            .lock()
            .unwrap()
            .get(&(camera_id, StreamQuality::Main))
            .map(|o| o.url.clone())
    }

    pub(crate) fn main_cameras(&self) -> Vec<Uuid> {
        self.open
            .lock()
            .unwrap()
            .keys()
            .filter(|(_, q)| *q == StreamQuality::Main)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Closes both streams of the camera.
    pub(crate) async fn stop_camera(&self, camera_id: Uuid) {
        let closed: Vec<_> = {
            let mut open = self.open.lock().unwrap();
            [StreamQuality::Main, StreamQuality::Sub]
                .into_iter()
                .filter_map(|q| open.remove(&(camera_id, q)).map(|o| (q, o)))
                .collect()
        };
        for (q, o) in closed {
            self.close(camera_id, q, o).await;
        }
        self.urls.lock().unwrap().remove(&camera_id);
    }

    pub(crate) async fn shutdown(&self) {
        let cameras: HashSet<Uuid> = self
            .open
            .lock()
            .unwrap()
            .keys()
            .map(|(id, _)| *id)
            .collect();
        for id in cameras {
            self.stop_camera(id).await;
        }
    }
}

/// The tap that pushes each access unit into the ring buffer. While someone
/// else holds the buffer, units are dropped up to the next keyframe.
fn feed_ring(
    camera_id: Uuid,
    ring_buffer: Arc<Mutex<RingBuffer>>,
) -> impl Fn(TapItem<'_>) + Send + Sync + 'static {
    let reporter = crate::branch_drop::DropReporter::new(camera_id, "ring_buffer");
    let skipping = AtomicBool::new(false);
    move |item| {
        let TapItem::Frame(frame) = item else {
            // A gap or a new session: start again at a keyframe.
            skipping.store(true, Ordering::Relaxed);
            return;
        };
        if skipping.load(Ordering::Relaxed) && !frame.keyframe {
            reporter.dropped(1);
            return;
        }
        let Ok(mut rb) = ring_buffer.try_lock() else {
            skipping.store(true, Ordering::Relaxed);
            reporter.dropped(1);
            return;
        };
        skipping.store(false, Ordering::Relaxed);
        rb.push(TimestampedFrame {
            pts: Duration::from_micros(u64::try_from(frame.pts_us).unwrap_or(0)),
            data: Arc::from(frame.data),
            is_keyframe: frame.keyframe,
        });
    }
}

/// The URL reeflow dials. The main stream asks for the camera's audio
/// backchannel, for talk; reeflow dials again without it when the camera
/// refuses.
fn source_url(url: &str, quality: StreamQuality) -> String {
    if quality == StreamQuality::Main && !url.contains('#') {
        format!("{url}#backchannel=1")
    } else {
        url.to_owned()
    }
}

/// The stream name RTSP viewers ask for: the restream path without its
/// leading slash.
fn path_name(camera_id: Uuid, quality: StreamQuality) -> String {
    restream_path(camera_id, quality)
        .trim_start_matches('/')
        .to_owned()
}

#[cfg(test)]
mod tests {
    #[test]
    fn down_reasons_sort_into_probe_errors() {
        use super::ProbeError;
        let sort = ProbeError::from_down_reason;
        assert!(matches!(
            sort("authentication failed: credentials refused"),
            ProbeError::Auth(_)
        ));
        assert!(matches!(sort("DESCRIBE answered 401"), ProbeError::Auth(_)));
        assert!(matches!(
            sort("unsupported stream: no media"),
            ProbeError::NoVideo(_)
        ));
        assert!(matches!(
            sort("cannot connect: Connection refused"),
            ProbeError::Connect(_)
        ));
        assert!(matches!(
            sort("no answer to DESCRIBE in time"),
            ProbeError::Connect(_)
        ));
    }

    use super::*;

    #[test]
    fn only_the_main_stream_asks_for_the_backchannel() {
        assert_eq!(
            source_url("rtsp://cam/main", StreamQuality::Main),
            "rtsp://cam/main#backchannel=1"
        );
        assert_eq!(
            source_url("rtsp://cam/sub", StreamQuality::Sub),
            "rtsp://cam/sub"
        );
        assert_eq!(
            source_url("rtsp://cam/main#timeout=5", StreamQuality::Main),
            "rtsp://cam/main#timeout=5"
        );
    }
}
