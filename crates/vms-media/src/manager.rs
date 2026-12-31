use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::event::Event;
use vms_core::{RecordingChunkEvent, VmsError};

use crate::motion::MotionMode;
use crate::reeflow_media::{
    Link, ProbeError, ProbeResult, ReeflowMedia, ReeflowSettings, StreamFactsEvent, Use,
};
use crate::restream::StreamQuality;
use crate::ring_buffer::RingBuffer;

// -- Config --

/// Configuration for [`MediaManager`].
pub struct MediaConfig {
    /// Directory where MP4 chunk files are written.
    pub recording_dir: PathBuf,
    /// Duration of each recording chunk in seconds (default: 300 = 5 minutes).
    pub chunk_duration_secs: u64,
    /// Address and port for the RTSP restream server (e.g. "0.0.0.0:8554").
    pub rtsp_bind: String,
    /// Host advertised in restream URLs instead of the detected one.
    pub rtsp_public_host: Option<String>,
    /// Port advertised in restream URLs instead of the bind port.
    pub rtsp_public_port: Option<u16>,
    /// Minimum spacing between timeline thumbnail captures, in seconds
    /// (default: 30).
    pub thumbnail_interval_secs: u64,
    /// How long a camera stream may receive no data before it is restarted
    /// (default: 20 s).
    pub stall_timeout: Duration,
    /// Threads of the reeflow engine (default: 1). The first manager in the
    /// process starts the engine, so later managers share its threads.
    pub reeflow_worker_threads: usize,
    /// Digest credentials for viewers of the restream server; none asked
    /// when `None` (default).
    pub restream_credentials: Option<crate::RestreamCredentials>,
    /// Reverse proxies of the HTTP API. RTSP carries no forwarded address,
    /// so the restream doesn't count them as local viewers.
    pub trusted_proxies: std::sync::Arc<vms_core::net::TrustedProxies>,
    /// Who may connect to the restream port (`rtsp.allowed_networks`).
    pub restream_networks: std::sync::Arc<vms_core::net::Networks>,
    /// Also take restream viewers whose Digest sends no `qop` (RFC 2069).
    pub restream_digest_rfc2069: bool,
    /// Serve the restream as RTSPS with this certificate; `None` serves
    /// plain RTSP.
    pub restream_tls: Option<crate::RestreamTls>,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            recording_dir: PathBuf::from("/var/lib/reeframe/recordings"),
            chunk_duration_secs: 300,
            rtsp_bind: "0.0.0.0:8554".into(),
            rtsp_public_host: None,
            rtsp_public_port: None,
            thumbnail_interval_secs: 30,
            stall_timeout: Duration::from_secs(20),
            reeflow_worker_threads: crate::engine::DEFAULT_WORKER_THREADS,
            restream_credentials: None,
            restream_tls: None,
            trusted_proxies: Default::default(),
            restream_networks: std::sync::Arc::new(vms_core::net::Networks::restream_default()),
            restream_digest_rfc2069: false,
        }
    }
}

/// Motion runs when the camera's switch is on (unset counts as off) or a
/// pipeline requires its events.
fn motion_wanted(enabled: Option<bool>, required: bool) -> bool {
    enabled.unwrap_or(false) || required
}

/// Thumbnails are scrub previews for recorded footage, so they run only
/// while recording and only when the camera's switch is on.
fn thumbnails_wanted(enabled: Option<bool>, recording: bool) -> bool {
    enabled.unwrap_or(false) && recording
}

/// A started restream: the codec once the camera sent video, and whether
/// video flows now (else the camera is still connecting).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestreamStart {
    pub codec: Option<String>,
    pub live: bool,
}

/// Suffixes of temp files that are renamed or deleted once their write
/// finishes, so any still present at startup are partial writes.
const STALE_TMP_SUFFIXES: [&str; 2] = [".faststart.tmp", ".export_trim.tmp.mp4"];

/// Remove temp files left by a previous process.
///
/// `export_range` writes next to the chunk it works on and cleans up on success,
/// so a match here is usually from a process killed mid-write. The
/// `.faststart.tmp` files come from older versions. Chunks sit either directly in `recording_dir` (older layout) or
/// in its per-camera folders, so both levels are scanned. Runs once in
/// `MediaManager::new()`. Best-effort: a leftover file is only clutter.
fn cleanup_stale_tmp_files(recording_dir: &Path) {
    let entries = match std::fs::read_dir(recording_dir) {
        Ok(entries) => entries,
        Err(e) => {
            tracing::warn!(error = %e, dir = %recording_dir.display(), "Failed to scan recording dir for stale tmp files");
            return;
        }
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Ok(sub) = std::fs::read_dir(&path) {
                for sub_entry in sub.flatten() {
                    remove_if_stale_tmp(&sub_entry.path());
                }
            }
        } else {
            remove_if_stale_tmp(&path);
        }
    }
}

fn remove_if_stale_tmp(path: &Path) {
    let name = path.to_string_lossy();
    if !STALE_TMP_SUFFIXES
        .iter()
        .any(|suffix| name.ends_with(suffix))
    {
        return;
    }
    match std::fs::remove_file(path) {
        Ok(()) => tracing::info!(path = %path.display(), "Removed stale tmp file"),
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "Failed to remove stale tmp file")
        }
    }
}

// -- MediaManager --

/// Manages the cameras, which run on reeflow.
///
/// A camera's main stream stays open only while something needs it:
/// recording, the main restream, a ring buffer, or a hold from
/// [`hold_live`](Self::hold_live). Once the last of those goes away it
/// closes, so an idle camera doesn't keep a high-bitrate connection (and one
/// of its few RTSP sessions) open. The sub stream opens for a sub restream or
/// analytics. Going live never implies recording.
pub struct MediaManager {
    config: MediaConfig,
    /// Each camera's `motion_detection_enabled`. A camera missing here counts
    /// as disabled (see `motion_wanted`).
    motion_enabled: Mutex<HashMap<Uuid, bool>>,
    /// Cameras a pipeline needs motion events from, which keeps motion
    /// running even when the camera's own switch is off.
    motion_required: Mutex<HashSet<Uuid>>,
    /// Each camera's motion detection mode. A camera missing here uses the
    /// default.
    motion_modes: Mutex<HashMap<Uuid, MotionMode>>,
    /// Each camera's `thumbnails_enabled`. A camera missing here counts as
    /// disabled, matching the column default.
    thumbnails_enabled: Mutex<HashMap<Uuid, bool>>,
    reeflow: Arc<ReeflowMedia>,
    catalog: Arc<crate::ChunkCatalog>,
    stream_facts: Mutex<Option<mpsc::UnboundedReceiver<StreamFactsEvent>>>,
    /// Each camera's last event picture and when it was taken, so a burst
    /// of events decodes one picture.
    last_event_picture: Mutex<HashMap<Uuid, EventPicture>>,
}

/// A camera's last event JPEG and when it was taken.
type EventPicture = (Instant, Arc<Vec<u8>>);

/// How long one event picture serves the camera's following events.
const EVENT_PICTURE_REUSE: Duration = Duration::from_secs(2);

impl MediaManager {
    /// Create a new `MediaManager` and start the reeflow engine and its RTSP
    /// restream server. Must be called on a Tokio runtime.
    ///
    /// `event_tx` receives motion, scene-change and tamper events; it is the
    /// same channel `vms-sources` adapters publish onto, bridged to the
    /// `EventBus` in `main.rs`. `chunk_event_tx` carries recording-chunk
    /// lifecycle events and `pipeline_live_tx` announces cameras coming up.
    /// The channels keep this crate free of `vms-db`/`vms-engine` dependencies.
    pub fn new(
        config: MediaConfig,
        event_tx: mpsc::UnboundedSender<Event>,
        chunk_event_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
        pipeline_live_tx: mpsc::UnboundedSender<Uuid>,
    ) -> Result<Self, VmsError> {
        std::fs::create_dir_all(&config.recording_dir)?;
        cleanup_stale_tmp_files(&config.recording_dir);
        let engine = crate::engine::engine(config.reeflow_worker_threads)?;
        let settings = ReeflowSettings {
            rtsp_bind: config.rtsp_bind.clone(),
            public_host: config.rtsp_public_host.clone(),
            public_port: config.rtsp_public_port,
            stall_timeout: config.stall_timeout,
            recording_dir: config.recording_dir.clone(),
            chunk_duration: Duration::from_secs(config.chunk_duration_secs),
            credentials: config.restream_credentials.clone(),
            trusted_proxies: config.trusted_proxies.clone(),
            restream_networks: config.restream_networks.clone(),
            digest_rfc2069: config.restream_digest_rfc2069,
            tls: config.restream_tls.clone(),
        };
        let (facts_tx, facts_rx) = mpsc::unbounded_channel();
        let reeflow = ReeflowMedia::start(
            engine,
            settings,
            pipeline_live_tx,
            facts_tx,
            chunk_event_tx,
            event_tx,
        )?;
        tracing::info!(
            worker_threads = config.reeflow_worker_threads,
            "reeflow engine started"
        );
        Ok(Self {
            catalog: Arc::new(crate::ChunkCatalog::new(&config.recording_dir)),
            config,
            reeflow: Arc::new(reeflow),
            motion_enabled: Mutex::new(HashMap::new()),
            motion_required: Mutex::new(HashSet::new()),
            motion_modes: Mutex::new(HashMap::new()),
            thumbnails_enabled: Mutex::new(HashMap::new()),
            stream_facts: Mutex::new(Some(facts_rx)),
            last_event_picture: Mutex::new(HashMap::new()),
        })
    }

    /// Opens `url` (credentials in it) just long enough to read the codec
    /// and size of its first keyframe, within `timeout`. A camera stream
    /// already open on the same URL answers instead of a new connection.
    pub async fn probe(&self, url: &str, timeout: Duration) -> Result<ProbeResult, ProbeError> {
        self.reeflow.probe(url, timeout).await
    }

    /// Saves a JPEG of the camera's main stream as the picture of event
    /// `event_id`, at the next keyframe. Returns `false` without saving
    /// when the camera's main stream isn't open.
    pub async fn save_event_snapshot(
        &self,
        camera_id: Uuid,
        event_id: Uuid,
    ) -> Result<bool, VmsError> {
        if !self.is_running(camera_id) {
            return Ok(false);
        }
        let recent = self
            .last_event_picture
            .lock()
            .unwrap()
            .get(&camera_id)
            .filter(|(at, _)| at.elapsed() < EVENT_PICTURE_REUSE)
            .map(|(_, jpeg)| jpeg.clone());
        let jpeg = match recent {
            Some(j) => j,
            None => {
                let j = Arc::new(self.reeflow.capture_snapshot(camera_id, false, 80).await?);
                self.last_event_picture
                    .lock()
                    .unwrap()
                    .insert(camera_id, (Instant::now(), j.clone()));
                j
            }
        };
        let path = crate::event_snapshot::path(&self.config.recording_dir, camera_id, event_id);
        if let Some(dir) = path.parent() {
            tokio::fs::create_dir_all(dir).await?;
        }
        tokio::fs::write(&path, jpeg.as_slice()).await?;
        Ok(true)
    }

    /// The codec and size of each camera stream as it opens, for storing.
    /// The receiver can be taken once.
    pub fn take_stream_facts(&self) -> Option<mpsc::UnboundedReceiver<StreamFactsEvent>> {
        self.stream_facts.lock().unwrap().take()
    }

    /// Keep the camera's main stream open, opening it if needed, until
    /// [`release_live`](Self::release_live). For automation pipelines that
    /// use the camera. Use [`start_recording`](Self::start_recording) to record.
    ///
    /// `sub_rtsp_url` is the camera's low-resolution sub stream, if it has
    /// one (credentials already in the URL, same as `rtsp_url`). It is only
    /// opened when motion detection, thumbnails or a sub restream need it, so a
    /// camera that just records holds a single connection.
    pub async fn hold_live(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<(), VmsError> {
        let r = &self.reeflow;
        r.set_urls(camera_id, rtsp_url, sub_rtsp_url).await;
        r.open(camera_id, StreamQuality::Main, rtsp_url, Use::Held);
        self.reconcile_analytics(camera_id).await;
        Ok(())
    }

    /// Undo [`hold_live`](Self::hold_live), closing the main stream if
    /// nothing else needs it.
    pub async fn release_live(&self, camera_id: Uuid) {
        self.reeflow
            .release(camera_id, StreamQuality::Main, Use::Held)
            .await;
        self.reconcile_analytics(camera_id).await;
    }

    /// Starts WebRTC sessions, which play the cameras and, as `hosts` allows,
    /// talk to them and play the Chunks in
    /// [`playback_catalog`](Self::playback_catalog).
    pub async fn start_live_sessions(
        &self,
        config: crate::LiveConfig,
        hosts: crate::LiveHosts,
    ) -> Result<crate::LiveSessions, VmsError> {
        crate::reeflow_live::start(&self.reeflow, config, hosts, self.catalog.clone()).await
    }

    /// The credentials RTSP restream viewers need, when the restream server
    /// asks for them.
    pub fn restream_credentials(&self) -> Option<&crate::RestreamCredentials> {
        self.config.restream_credentials.as_ref()
    }

    /// The restream's TLS settings, `None` while it is plain RTSP.
    /// The address the RTSP restream server listens on, its port resolved.
    pub fn rtsp_addr(&self) -> std::net::SocketAddr {
        self.reeflow.rtsp_addr()
    }

    pub fn restream_tls(&self) -> Option<&crate::RestreamTls> {
        self.config.restream_tls.as_ref()
    }

    /// The Chunks WebRTC sessions may play. The owner of the recordings
    /// table keeps it filled.
    pub fn playback_catalog(&self) -> Arc<crate::ChunkCatalog> {
        self.catalog.clone()
    }

    /// Start recording for a camera, opening its main stream if needed.
    /// No-op if already recording.
    pub async fn start_recording(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<(), VmsError> {
        let r = &self.reeflow;
        r.set_urls(camera_id, rtsp_url, sub_rtsp_url).await;
        r.start_recording(camera_id, rtsp_url);
        self.reconcile_analytics(camera_id).await;
        Ok(())
    }

    /// Stop recording for a camera, then close the main stream if nothing
    /// else needs it. No-op if the camera is not recording.
    pub async fn stop_recording(&self, camera_id: Uuid) -> Result<(), VmsError> {
        self.reeflow.stop_recording(camera_id).await;
        self.reconcile_analytics(camera_id).await;
        Ok(())
    }

    /// Return `true` if the camera is recording.
    pub fn is_recording(&self, camera_id: Uuid) -> bool {
        self.reeflow.is_recording(camera_id)
    }

    /// Start the RTSP restream of a camera's stream and serve its path at
    /// once: a viewer's DESCRIBE waits for the camera's answer, so it can
    /// catch the camera's first keyframe. Fails at once when the camera is
    /// known to be down.
    pub async fn start_restream(
        &self,
        camera_id: Uuid,
        quality: StreamQuality,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<RestreamStart, VmsError> {
        let r = &self.reeflow;
        let already = r.uses(camera_id, quality, Use::Restream);
        if !already {
            r.set_urls(camera_id, rtsp_url, sub_rtsp_url).await;
            let url = match quality {
                StreamQuality::Main => rtsp_url,
                StreamQuality::Sub => sub_rtsp_url.ok_or_else(|| {
                    VmsError::Media(format!(
                        "camera {camera_id} has no sub-stream configured, cannot start sub restream"
                    ))
                })?,
            };
            r.open(camera_id, quality, url, Use::Restream);
        }
        let started = match r.link(camera_id, quality) {
            None => Err(VmsError::Media(format!(
                "camera {camera_id} {quality:?} can't be opened"
            ))),
            Some(Link::Down) => Err(VmsError::Media(format!(
                "camera {camera_id} {quality:?} is not available"
            ))),
            Some(link) => r.publish(camera_id, quality).map(|()| RestreamStart {
                codec: r.current_codec(camera_id, quality),
                live: link == Link::Live,
            }),
        };
        match started {
            Ok(started) => {
                if !already {
                    tracing::info!(
                        camera_id = %camera_id,
                        ?quality,
                        live = started.live,
                        restream = %r.restream_url(camera_id, quality).unwrap_or_default(),
                        "Restream registered",
                    );
                    self.reconcile_analytics(camera_id).await;
                }
                Ok(started)
            }
            // A camera that is down gives its restream up, so nothing keeps
            // dialing it after the viewer got the error.
            Err(e) => {
                r.release(camera_id, quality, Use::Restream).await;
                Err(e)
            }
        }
    }

    /// Waits up to `limit` for the stream's first video and returns its codec.
    pub async fn wait_for_codec(
        &self,
        camera_id: Uuid,
        quality: StreamQuality,
        limit: Duration,
    ) -> Option<String> {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            if let Some(codec) = self.reeflow.current_codec(camera_id, quality) {
                return Some(codec);
            }
            if tokio::time::Instant::now() >= deadline || !self.reeflow.is_open(camera_id, quality)
            {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Stop the RTSP restream of a camera's stream, then close the stream if
    /// nothing else uses it. No-op if not restreaming.
    pub async fn stop_restream(&self, camera_id: Uuid, quality: StreamQuality) {
        self.reeflow
            .release(camera_id, quality, Use::Restream)
            .await;
        self.reconcile_analytics(camera_id).await;
    }

    /// Stop everything a camera runs: recording, restreams, analytics and
    /// both streams.
    pub async fn stop_live(&self, camera_id: Uuid) -> Result<(), VmsError> {
        self.reeflow
            .reconcile_analytics(camera_id, None, None)
            .await;
        self.reeflow.stop_camera(camera_id).await;
        Ok(())
    }

    /// Stop every camera and the restream server.
    pub async fn shutdown(&self) -> Result<(), VmsError> {
        self.reeflow.shutdown().await;
        tracing::info!("MediaManager shut down");
        Ok(())
    }

    /// Point a camera at new stream URLs. A running stream switches to its
    /// new URL at once and keeps its recording and viewers.
    /// Lets WebRTC sessions open the camera on demand, without opening
    /// anything now. A stream already open moves to a changed URL.
    pub async fn offer_camera(&self, camera_id: Uuid, rtsp_url: &str, sub_rtsp_url: Option<&str>) {
        self.reeflow
            .set_urls(camera_id, rtsp_url, sub_rtsp_url)
            .await;
    }

    /// The main URL live sessions would open the camera with.
    pub fn offered_main_url(&self, camera_id: Uuid) -> Option<String> {
        self.reeflow.known_main_url(camera_id)
    }

    /// Undoes [`Self::offer_camera`] for a camera with no open stream.
    pub fn withdraw_camera(&self, camera_id: Uuid) {
        self.reeflow.forget_urls(camera_id);
    }

    pub async fn set_stream_urls(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) {
        self.reeflow
            .set_urls(camera_id, rtsp_url, sub_rtsp_url)
            .await;
        self.reconcile_analytics(camera_id).await;
    }

    /// Apply a camera's `motion_detection_enabled` setting, starting or
    /// stopping motion detection right away if the camera is live.
    pub async fn set_motion_detection_enabled(&self, camera_id: Uuid, enabled: bool) {
        self.motion_enabled
            .lock()
            .unwrap()
            .insert(camera_id, enabled);
        self.reconcile_analytics(camera_id).await;
    }

    /// Apply a camera's motion detection mode, restarting running motion
    /// detection in the new mode while the camera's streams keep running.
    pub async fn set_motion_detection_mode(&self, camera_id: Uuid, mode: MotionMode) {
        let previous = self.motion_modes.lock().unwrap().insert(camera_id, mode);
        if previous.unwrap_or_default() != mode {
            self.reconcile_analytics(camera_id).await;
        }
    }

    /// The motion detection mode in use for a camera, or `None` while motion
    /// detection is not running.
    pub fn effective_motion_mode(&self, camera_id: Uuid) -> Option<MotionMode> {
        self.reeflow.motion_mode(camera_id)
    }

    /// Apply a camera's `thumbnails_enabled` setting. Thumbnails are only
    /// captured while the camera records.
    pub async fn set_thumbnails_enabled(&self, camera_id: Uuid, enabled: bool) {
        self.thumbnails_enabled
            .lock()
            .unwrap()
            .insert(camera_id, enabled);
        self.reconcile_analytics(camera_id).await;
    }

    /// Keep motion detection running for `camera_id` while a pipeline
    /// listens for its events, regardless of the camera's own setting.
    pub async fn require_motion(&self, camera_id: Uuid) {
        self.motion_required.lock().unwrap().insert(camera_id);
        self.reconcile_analytics(camera_id).await;
    }

    /// Undo [`require_motion`](Self::require_motion).
    pub async fn release_motion(&self, camera_id: Uuid) {
        self.motion_required.lock().unwrap().remove(&camera_id);
        self.reconcile_analytics(camera_id).await;
    }

    fn motion_wanted(&self, camera_id: Uuid) -> bool {
        motion_wanted(
            self.motion_enabled.lock().unwrap().get(&camera_id).copied(),
            self.motion_required.lock().unwrap().contains(&camera_id),
        )
    }

    fn thumbnails_wanted(&self, camera_id: Uuid) -> bool {
        thumbnails_wanted(
            self.thumbnails_enabled
                .lock()
                .unwrap()
                .get(&camera_id)
                .copied(),
            self.is_recording(camera_id),
        )
    }

    /// Start or stop motion detection and thumbnail capture to match what
    /// the camera currently needs. Does nothing for a camera that isn't live.
    async fn reconcile_analytics(&self, camera_id: Uuid) {
        let r = &self.reeflow;
        let live = r.is_open(camera_id, StreamQuality::Main)
            || r.uses(camera_id, StreamQuality::Sub, Use::Restream);
        let motion = (live && self.motion_wanted(camera_id)).then(|| {
            self.motion_modes
                .lock()
                .unwrap()
                .get(&camera_id)
                .copied()
                .unwrap_or_default()
        });
        let thumbnails = (live && self.thumbnails_wanted(camera_id)).then(|| {
            (
                self.config.recording_dir.join("thumbnails"),
                Duration::from_secs(self.config.thumbnail_interval_secs),
            )
        });
        r.reconcile_analytics(camera_id, motion, thumbnails).await;
    }

    /// Return the restream URL for a camera/quality if that restream is active.
    pub fn restream_url(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        self.reeflow.restream_url(camera_id, quality)
    }

    /// Feed a camera's main stream into `ring_buffer`. Fails if the camera's
    /// main stream isn't open.
    pub fn attach_ring_buffer(
        &self,
        camera_id: Uuid,
        ring_buffer: Arc<Mutex<RingBuffer>>,
    ) -> Result<(), VmsError> {
        self.reeflow.attach_ring_buffer(camera_id, ring_buffer)
    }

    /// Stop feeding the camera's ring buffer. No-op if there is none.
    ///
    /// Doesn't close the main stream itself: a ring buffer only runs for a
    /// pipeline that also holds the camera, and that hold's release does.
    pub fn detach_ring_buffer(&self, camera_id: Uuid) -> Result<(), VmsError> {
        self.reeflow.detach_ring_buffer(camera_id);
        Ok(())
    }

    /// Return the codec currently in use for a camera/quality's restream, if running.
    pub fn restream_codec(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        let r = &self.reeflow;
        r.uses(camera_id, quality, Use::Restream)
            .then(|| r.current_codec(camera_id, quality))
            .flatten()
    }

    /// The codec of the camera's main stream, if it is open and connected.
    pub fn main_codec(&self, camera_id: Uuid) -> Option<String> {
        self.reeflow.current_codec(camera_id, StreamQuality::Main)
    }

    /// Return `true` if a camera's main stream is open, whether or not it is
    /// recording (see [`is_recording`](Self::is_recording)).
    pub fn is_running(&self, camera_id: Uuid) -> bool {
        self.reeflow.is_open(camera_id, StreamQuality::Main)
    }

    /// How the camera's main stream is doing; the default when it was never
    /// held.
    pub fn camera_status(&self, camera_id: Uuid) -> crate::CameraStatus {
        self.reeflow.statuses.get(camera_id)
    }

    /// The status of every camera whose main stream was ever held.
    pub fn camera_statuses(&self) -> HashMap<Uuid, crate::CameraStatus> {
        self.reeflow.statuses.all()
    }

    /// Return the cameras whose main stream is open.
    pub fn running_cameras(&self) -> Vec<Uuid> {
        self.reeflow.main_cameras()
    }

    /// Return the main stream URL of every camera whose main stream is open.
    pub fn rtsp_urls(&self) -> HashMap<Uuid, String> {
        let r = &self.reeflow;
        r.main_cameras()
            .into_iter()
            .filter_map(|id| Some((id, r.main_url(id)?)))
            .collect()
    }

    /// Capture a single still frame from a live camera and write it to
    /// `output_dir` as JPEG, or PNG when `format` is `"png"`. Uses the
    /// camera's open stream, so no second RTSP connection is opened.
    ///
    /// Returns the path of the written file on success.
    pub async fn capture_snapshot(
        &self,
        camera_id: Uuid,
        format: &str,
        quality: u8,
        output_dir: &Path,
    ) -> Result<PathBuf, VmsError> {
        let image = self
            .reeflow
            .capture_snapshot(camera_id, format == "png", quality)
            .await?;
        std::fs::create_dir_all(output_dir)
            .map_err(|e| VmsError::Media(format!("create snapshot dir: {e}")))?;
        let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
        let ext = if format == "png" { "png" } else { "jpg" };
        let output_path = output_dir.join(format!("snap_{}_{}.{}", camera_id.as_simple(), ts, ext));
        std::fs::write(&output_path, image)
            .map_err(|e| VmsError::Media(format!("write snapshot: {e}")))?;
        tracing::info!(camera_id = %camera_id, path = %output_path.display(), "Snapshot captured");
        Ok(output_path)
    }
}

#[cfg(test)]
mod tests {
    use super::{cleanup_stale_tmp_files, motion_wanted, thumbnails_wanted};

    #[test]
    fn thumbnails_run_only_while_recording_and_only_when_enabled() {
        assert!(!thumbnails_wanted(None, true));
        assert!(!thumbnails_wanted(Some(true), false));
        assert!(!thumbnails_wanted(Some(false), true));
        assert!(thumbnails_wanted(Some(true), true));
    }

    #[test]
    fn motion_runs_when_enabled_or_required() {
        assert!(!motion_wanted(None, false));
        assert!(motion_wanted(Some(true), false));
        assert!(motion_wanted(Some(false), true));
        assert!(!motion_wanted(Some(false), false));
    }
    use uuid::Uuid;

    /// A scratch dir under the system temp dir, unique per test run, cleaned
    /// up on drop.
    struct ScratchDir(std::path::PathBuf);

    impl ScratchDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("vms-media-test-{name}-{}", Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).ok();
        }
    }

    #[test]
    fn removes_only_faststart_tmp_files() {
        let dir = ScratchDir::new("removes-only-faststart-tmp");
        let stale = dir.0.join("cam_abc_20260101_chunk00000.mp4.faststart.tmp");
        let chunk = dir.0.join("cam_abc_20260101_chunk00000.mp4");
        std::fs::write(&stale, b"").unwrap();
        std::fs::write(&chunk, b"").unwrap();

        cleanup_stale_tmp_files(&dir.0);

        assert!(!stale.exists());
        assert!(chunk.exists());
    }

    #[test]
    fn removes_tmp_files_from_camera_folders_and_keeps_chunks() {
        let dir = ScratchDir::new("removes-tmp-in-camera-folder");
        let cam = dir.0.join("cam_abc");
        std::fs::create_dir_all(&cam).unwrap();
        let chunk = cam.join("cam_abc_20260101_chunk00000.mp4");
        let faststart = cam.join("cam_abc_20260101_chunk00000.mp4.faststart.tmp");
        let trim = cam.join("cam_abc_20260101_chunk00000.mp4.export_trim.tmp.mp4");
        for path in [&chunk, &faststart, &trim] {
            std::fs::write(path, b"").unwrap();
        }

        cleanup_stale_tmp_files(&dir.0);

        assert!(chunk.exists());
        assert!(!faststart.exists());
        assert!(!trim.exists());
    }

    #[test]
    fn missing_dir_does_not_panic() {
        cleanup_stale_tmp_files(std::path::Path::new("/nonexistent/does/not/exist"));
    }

    // -- Main stream lifecycle --

    use super::{MediaConfig, MediaManager, StreamQuality};

    /// Nothing listens here, so the main stream opens but never connects.
    const UNREACHABLE: &str = "rtsp://127.0.0.1:1/none";

    fn manager(dir: &ScratchDir) -> MediaManager {
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            rtsp_public_host: Some("127.0.0.1".into()),
            ..Default::default()
        };
        MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap()
    }

    /// A manager that runs every camera on reeflow, with the receiver of
    /// its live announcements.
    fn reeflow_manager(
        dir: &ScratchDir,
    ) -> (MediaManager, tokio::sync::mpsc::UnboundedReceiver<Uuid>) {
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, live_rx) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            rtsp_public_host: Some("127.0.0.1".into()),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        (media, live_rx)
    }

    /// A reeflow manager with 4 s chunks, and the receiver of its chunk
    /// events.
    fn reeflow_recorder(
        dir: &std::path::Path,
    ) -> (
        MediaManager,
        tokio::sync::mpsc::UnboundedReceiver<vms_core::RecordingChunkEvent>,
    ) {
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, chunk_rx) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.to_path_buf(),
            chunk_duration_secs: 4,
            rtsp_bind: "127.0.0.1:0".into(),
            rtsp_public_host: Some("127.0.0.1".into()),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        (media, chunk_rx)
    }

    /// The next chunk event within `secs` seconds.
    async fn next_chunk_event(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<vms_core::RecordingChunkEvent>,
        secs: u64,
    ) -> vms_core::RecordingChunkEvent {
        tokio::time::timeout(std::time::Duration::from_secs(secs), rx.recv())
            .await
            .expect("no chunk event in time")
            .expect("chunk events ended")
    }

    #[tokio::test]
    async fn a_reeflow_camera_records_chunks_named_and_reported_like_gstreamer_ones() {
        use vms_core::RecordingChunkEvent::{Closed, Opened};

        let dir = ScratchDir::new("reeflow-record");
        let (media, mut chunks) = reeflow_recorder(&dir.0);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);

        media.start_recording(cam, &url, None).await.unwrap();
        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        assert!(media.is_recording(cam));
        assert!(media.is_running(cam));

        let Opened {
            camera_id,
            file_path: first,
            chunk_index,
            codec,
            ..
        } = next_chunk_event(&mut chunks, 15).await
        else {
            panic!("expected the first chunk to open");
        };
        assert_eq!((camera_id, chunk_index), (cam, 0));
        assert_eq!(codec.as_deref(), Some("H264"));
        let simple = cam.as_simple().to_string();
        let expected_dir = dir.0.join(format!("cam_{simple}"));
        assert!(first.starts_with(expected_dir.to_str().unwrap()), "{first}");
        assert!(first.ends_with("_chunk00000.mp4"), "{first}");

        let Closed {
            file_path,
            size_bytes,
            ..
        } = next_chunk_event(&mut chunks, 15).await
        else {
            panic!("expected the first chunk to close");
        };
        assert_eq!(file_path, first);
        assert!(size_bytes > 0);
        assert!(mp4_frames(&first) >= 30, "{} frames", mp4_frames(&first));

        // Stopping the restream ends its viewers but not the recording.
        media.stop_restream(cam, StreamQuality::Main).await;
        let Opened {
            file_path: second,
            chunk_index,
            ..
        } = next_chunk_event(&mut chunks, 15).await
        else {
            panic!("expected the second chunk to open");
        };
        assert_eq!(chunk_index, 1);
        assert_eq!(
            proxy.open.lock().unwrap().len(),
            2,
            "more than one camera connection"
        );
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;

        media.stop_recording(cam).await.unwrap();
        let Ok(Closed { file_path, .. }) = chunks.try_recv() else {
            panic!("stop_recording returned before the last chunk closed");
        };
        assert_eq!(file_path, second);
        assert!(mp4_frames(&second) > 0);

        // The existing export reads reeflow chunks, across the boundary.
        let output = dir.0.join("export.mp4");
        let pieces = [&first, &second].map(|p| crate::ExportChunk {
            file_path: p.to_string(),
            trim_start_ns: None,
            trim_stop_ns: None,
        });
        crate::export_range(&pieces, "H264", &output).unwrap();
        let exported = mp4_frames(output.to_str().unwrap());
        assert_eq!(exported, mp4_frames(&first) + mp4_frames(&second));
        assert!(!media.is_recording(cam));
        assert!(!media.is_running(cam));
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_camera_fills_a_ring_buffer_that_extracts_a_playable_clip() {
        use crate::RingBufferManager;
        use vms_core::RingBufferMode;

        let dir = ScratchDir::new("reeflow-ring");
        let (media, mut live_rx) = reeflow_manager(&dir);
        let media = std::sync::Arc::new(media);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        let rings = RingBufferManager::new(media.clone());

        assert!(rings.start(cam, 10, RingBufferMode::Memory).is_err());
        media.hold_live(cam, &url, None).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), live_rx.recv())
            .await
            .unwrap();
        rings.start(cam, 10, RingBufferMode::Memory).unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;

        let pts = rings.latest_pts(cam).expect("the ring buffer is empty");
        let clip = rings.extract_clip(cam, 2, 0, pts, &dir.0).await.unwrap();
        assert!(mp4_frames(clip.to_str().unwrap()) >= 15);

        rings.stop(cam).unwrap();
        media.release_live(cam).await;
        assert!(!media.is_running(cam));
    }

    #[tokio::test]
    async fn a_reeflow_camera_detects_motion_on_its_sub_stream_and_stops_with_it() {
        use crate::motion::MotionMode;
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-motion");
        let (event_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let main = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        let sub = format!(
            "rtsp://127.0.0.1:{}/cam",
            tcp_camera_with("h264_320x240_snow_3s.mp4")
        );

        media.set_motion_detection_enabled(cam, true).await;
        media.hold_live(cam, &main, Some(&sub)).await.unwrap();
        assert_eq!(
            media.effective_motion_mode(cam),
            Some(MotionMode::Keyframes)
        );
        let event = tokio::time::timeout(Duration::from_secs(15), events.recv())
            .await
            .expect("no motion event")
            .unwrap();
        assert_eq!(event.camera_id, Some(cam));

        media.set_motion_detection_mode(cam, MotionMode::Full).await;
        assert_eq!(media.effective_motion_mode(cam), Some(MotionMode::Full));

        media.release_live(cam).await;
        assert_eq!(media.effective_motion_mode(cam), None);
        assert!(!media.is_running(cam));
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_recording_reeflow_camera_writes_thumbnails_and_takes_snapshots() {
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-thumbs");
        let (media, _chunks) = reeflow_recorder(&dir.0);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());

        assert!(media
            .capture_snapshot(cam, "jpg", 80, &dir.0)
            .await
            .is_err());
        media.set_thumbnails_enabled(cam, true).await;
        media.start_recording(cam, &url, None).await.unwrap();

        let thumbs = dir
            .0
            .join("thumbnails")
            .join(format!("cam_{}", cam.as_simple()));
        let mut found = 0;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            found = std::fs::read_dir(&thumbs).map(|d| d.count()).unwrap_or(0);
            if found > 0 {
                break;
            }
        }
        assert!(found > 0, "no thumbnail written");

        let jpg = media
            .capture_snapshot(cam, "jpg", 80, &dir.0)
            .await
            .unwrap();
        assert_eq!(&std::fs::read(&jpg).unwrap()[..2], [0xff, 0xd8]);
        let png = media
            .capture_snapshot(cam, "png", 80, &dir.0)
            .await
            .unwrap();
        assert_eq!(&std::fs::read(&png).unwrap()[..4], b"\x89PNG");

        media.stop_recording(cam).await.unwrap();
        let after = std::fs::read_dir(&thumbs).unwrap().count();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(std::fs::read_dir(&thumbs).unwrap().count(), after);
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_chunk_left_open_by_a_crash_is_recovered_at_start() {
        use vms_core::RecordingChunkEvent::Opened;

        let dir = ScratchDir::new("reeflow-crash");
        let crashed = ScratchDir::new("reeflow-crashed");
        let (media, mut chunks) = reeflow_recorder(&dir.0);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());

        media.start_recording(cam, &url, None).await.unwrap();
        let Opened { file_path, .. } = next_chunk_event(&mut chunks, 15).await else {
            panic!("expected a chunk to open");
        };
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        // A copy of the open chunk and its journal is what a crash leaves.
        let open = std::path::PathBuf::from(&file_path);
        let cam_dir = crashed.0.join(open.parent().unwrap().file_name().unwrap());
        std::fs::create_dir_all(&cam_dir).unwrap();
        let copy = cam_dir.join(open.file_name().unwrap());
        let journal =
            |p: &std::path::Path| std::path::PathBuf::from(format!("{}.jnl", p.display()));
        std::fs::copy(journal(&open), journal(&copy)).unwrap();
        std::fs::copy(&open, &copy).unwrap();
        media.shutdown().await.unwrap();

        let (_after, _) = reeflow_recorder(&crashed.0);
        assert!(!journal(&copy).exists(), "the journal is still there");
        assert!(mp4_frames(copy.to_str().unwrap()) > 0);
    }

    /// Video frames an RTSP client reads from `url` in `secs` seconds. 0 when
    /// the URL can't be played.
    async fn rtsp_frames(url: String, secs: u64) -> u64 {
        use std::sync::atomic::{AtomicU64, Ordering};

        let engine = crate::engine::running().unwrap();
        let stream = reeflow::Stream::open(engine, None, &[url.as_str()]).unwrap();
        let count = std::sync::Arc::new(AtomicU64::new(0));
        let counting = count.clone();
        let tap = stream
            .tap(0, move |item| {
                if matches!(item, reeflow::TapItem::Frame(_)) {
                    counting.fetch_add(1, Ordering::Relaxed);
                }
            })
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
        drop(tap);
        count.load(Ordering::Relaxed)
    }

    #[tokio::test]
    async fn a_reeflow_camera_restreams_to_several_viewers_over_one_camera_connection() {
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-restream");
        let (media, mut live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);

        media.hold_live(cam, &url, None).await.unwrap();
        assert!(media.is_running(cam));
        let live = tokio::time::timeout(Duration::from_secs(10), live_rx.recv()).await;
        assert_eq!(live, Ok(Some(cam)), "the camera never went live");
        assert_eq!(media.main_codec(cam).as_deref(), Some("H264"));
        assert_eq!(media.restream_url(cam, StreamQuality::Main), None);

        let started = media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        assert_eq!(started.codec.as_deref(), Some("H264"));
        assert!(started.live);
        assert_eq!(
            media.restream_codec(cam, StreamQuality::Main).as_deref(),
            Some("H264")
        );
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert!(
            restream.ends_with(&format!("/{}", cam.as_simple())),
            "{restream}"
        );

        let (a, b) = tokio::join!(
            rtsp_frames(restream.clone(), 3),
            rtsp_frames(restream.clone(), 3)
        );
        assert!(a >= 10 && b >= 10, "viewers got {a} and {b} frames");
        assert_eq!(
            proxy.open.lock().unwrap().len(),
            2,
            "the camera has more than one connection"
        );

        let watching = tokio::spawn(rtsp_frames(restream.clone(), 8));
        tokio::time::sleep(Duration::from_secs(3)).await;
        media.stop_restream(cam, StreamQuality::Main).await;
        let watched = watching.await.unwrap();
        assert!(
            watched < 45,
            "a viewer kept watching the stopped restream: {watched} frames"
        );
        assert_eq!(media.restream_url(cam, StreamQuality::Main), None);
        assert_eq!(
            rtsp_frames(restream, 2).await,
            0,
            "the stopped restream still plays"
        );
        assert!(media.is_running(cam));

        media.release_live(cam).await;
        assert!(!media.is_running(cam));
        assert!(media.running_cameras().is_empty());
        media.shutdown().await.unwrap();
    }

    /// The status line of a bare DESCRIBE on `url`.
    async fn describe(url: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let port = url_port(url);
        let mut conn = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let req = format!("DESCRIBE {url} RTSP/1.0\r\nCSeq: 1\r\nAccept: application/sdp\r\n\r\n");
        conn.write_all(req.as_bytes()).await.unwrap();
        let mut buf = vec![0; 1024];
        let n = conn.read(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf[..n])
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    #[tokio::test]
    async fn a_restream_is_served_when_start_returns_and_refused_while_the_camera_is_down() {
        use std::time::{Duration, Instant};

        let dir = ScratchDir::new("reeflow-restream-ready");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);

        let started = Instant::now();
        let first = media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(!first.live, "live before the camera answered");
        // DESCRIBE waits for the camera instead of answering 404.
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert_eq!(describe(&restream).await, "RTSP/1.0 200 OK");
        assert_eq!(
            media
                .wait_for_codec(cam, StreamQuality::Main, Duration::from_secs(10))
                .await
                .as_deref(),
            Some("H264")
        );
        let again = media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        assert!(again.live);

        proxy.down();
        let deadline = Instant::now() + Duration::from_secs(30);
        while media.reeflow.link(cam, StreamQuality::Main) != Some(crate::reeflow_media::Link::Down)
        {
            assert!(Instant::now() < deadline, "the camera never went down");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .is_err());
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_restream_plays_again_after_the_camera_connection_drops() {
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-reconnect");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);

        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert!(rtsp_frames(restream.clone(), 2).await > 0);

        proxy.cut();
        let mut frames = 0;
        for _ in 0..10 {
            frames = rtsp_frames(restream.clone(), 2).await;
            if frames > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(frames > 0, "the restream never played again");
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn chunks_stay_on_one_timeline_through_a_stall_and_a_10_s_outage() {
        use std::time::Duration;
        use vms_core::RecordingChunkEvent::{Closed, Discarded, Opened};

        let dir = ScratchDir::new("reeflow-camera-down");
        let (media, mut chunks) = reeflow_recorder(&dir.0);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);
        media.start_recording(cam, &url, None).await.unwrap();
        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        let mut events = Vec::new();
        let drain = |rx: &mut tokio::sync::mpsc::UnboundedReceiver<_>, out: &mut Vec<_>| {
            while let Ok(e) = rx.try_recv() {
                out.push(e);
            }
        };

        // Past 30 s a session counts as stable, so a drop no longer opens
        // reeflow's 300 s circuit.
        tokio::time::sleep(Duration::from_secs(32)).await;
        proxy.down();
        tokio::time::sleep(Duration::from_secs(10)).await;
        drain(&mut chunks, &mut events);
        let before = events.len();
        proxy.up();
        let resumed = tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(e) = chunks.recv().await {
                let opened = matches!(e, Opened { .. });
                events.push(e);
                if opened {
                    return;
                }
            }
        })
        .await;
        assert!(resumed.is_ok(), "recording did not resume after the drop");
        assert!(events.len() > before);
        assert!(
            rtsp_frames(restream, 2).await > 0,
            "the restream did not play after the drop"
        );

        // Then the frames around a Chunk's end arrive 2 s late and catch up,
        // so the next Chunk's first frame comes late.
        for _ in 0..2 {
            loop {
                let e = chunks.recv().await.unwrap();
                let opened = matches!(e, Opened { .. });
                events.push(e);
                if opened {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(3300)).await;
            proxy.stall_ms(2000).await;
        }
        tokio::time::sleep(Duration::from_secs(6)).await;
        media.stop_recording(cam).await.unwrap();
        drain(&mut chunks, &mut events);

        let mut timeline: Vec<(
            String,
            chrono::DateTime<chrono::Utc>,
            Option<chrono::DateTime<chrono::Utc>>,
        )> = Vec::new();
        for event in events {
            match event {
                Opened {
                    file_path,
                    start_time,
                    ..
                } => timeline.push((file_path, start_time, None)),
                Closed {
                    file_path,
                    end_time,
                    ..
                } => {
                    let chunk = timeline.iter_mut().find(|c| c.0 == file_path).unwrap();
                    chunk.2 = Some(end_time);
                }
                Discarded { file_path, .. } => timeline.retain(|c| c.0 != file_path),
            }
        }
        assert!(timeline.len() >= 6, "{} chunks", timeline.len());
        let mut gaps = Vec::new();
        for pair in timeline.windows(2) {
            let (prev_end, next_start) = (pair[0].2.unwrap(), pair[1].1);
            let gap = (next_start - prev_end).num_milliseconds();
            assert!(
                gap >= 0,
                "{} overlaps the chunk before by {} ms",
                pair[1].0,
                -gap
            );
            if gap > 0 {
                gaps.push(gap);
            }
        }
        // The outage shows as a gap; late frames don't.
        assert!(gaps.iter().any(|g| *g >= 9_000), "gaps of {gaps:?} ms");
        assert_eq!(gaps.len(), 1, "gaps of {gaps:?} ms");
        for (path, start, end) in &timeline {
            let end = end.unwrap_or_else(|| panic!("{path} never closed"));
            let media_us = reeflow::mp4_inspect(std::path::Path::new(path))
                .unwrap()
                .duration
                .as_micros() as i64;
            assert_eq!((end - *start).num_microseconds(), Some(media_us), "{path}");
        }
        media.shutdown().await.unwrap();
    }

    /// The first motion event for `cam` within `secs` seconds.
    async fn motion_event(
        events: &mut tokio::sync::mpsc::UnboundedReceiver<vms_core::event::Event>,
        cam: Uuid,
        secs: u64,
    ) -> bool {
        tokio::time::timeout(std::time::Duration::from_secs(secs), async {
            while let Some(event) = events.recv().await {
                if event.camera_id == Some(cam) {
                    return;
                }
            }
        })
        .await
        .is_ok()
    }
    #[tokio::test]
    async fn every_branch_resumes_after_the_camera_was_gone_for_10_s() {
        use std::time::Duration;
        use vms_core::RecordingChunkEvent::Opened;

        let dir = ScratchDir::new("reeflow-all-branches-down");
        let (event_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, mut chunks) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            chunk_duration_secs: 4,
            rtsp_bind: "127.0.0.1:0".into(),
            rtsp_public_host: Some("127.0.0.1".into()),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera_with("h264_320x240_snow_3s.mp4"));
        let main = format!("rtsp://127.0.0.1:{}/main", proxy.port);
        let sub = format!("rtsp://127.0.0.1:{}/sub", proxy.port);

        media.set_motion_detection_enabled(cam, true).await;
        media.hold_live(cam, &main, Some(&sub)).await.unwrap();
        media.start_recording(cam, &main, Some(&sub)).await.unwrap();
        for quality in [StreamQuality::Main, StreamQuality::Sub] {
            media
                .start_restream(cam, quality, &main, Some(&sub))
                .await
                .unwrap();
        }
        let restreams =
            [StreamQuality::Main, StreamQuality::Sub].map(|q| media.restream_url(cam, q).unwrap());
        assert!(
            motion_event(&mut events, cam, 15).await,
            "no motion before the drop"
        );

        // Past 30 s a session counts as stable, so a drop no longer opens
        // reeflow's 300 s circuit.
        tokio::time::sleep(Duration::from_secs(32)).await;
        proxy.down();
        tokio::time::sleep(Duration::from_secs(10)).await;
        while chunks.try_recv().is_ok() {}
        while events.try_recv().is_ok() {}
        proxy.up();

        let resumed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(Opened { .. }) = chunks.recv().await {
                    return;
                }
            }
        })
        .await;
        assert!(
            resumed.is_ok(),
            "recording did not resume after the drop: {events:#?}"
        );
        assert!(
            motion_event(&mut events, cam, 20).await,
            "motion did not resume"
        );
        for restream in restreams {
            assert!(
                rtsp_frames(restream.clone(), 2).await > 0,
                "{restream} did not play after the drop"
            );
        }
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn restreams_start_and_play_on_a_camera_that_takes_two_sessions() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-two-sessions");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::limited(tcp_camera(), 2);
        let main = format!("rtsp://127.0.0.1:{}/main", proxy.port);
        let sub = format!("rtsp://127.0.0.1:{}/sub", proxy.port);

        // Motion detection holds the sub stream beside the held main one.
        media.set_motion_detection_enabled(cam, true).await;
        media.hold_live(cam, &main, Some(&sub)).await.unwrap();
        for quality in [StreamQuality::Main, StreamQuality::Sub] {
            assert_eq!(
                media
                    .wait_for_codec(cam, quality, Duration::from_secs(10))
                    .await
                    .as_deref(),
                Some("H264"),
                "{quality:?} never connected"
            );
        }

        for quality in [StreamQuality::Sub, StreamQuality::Main] {
            let started = media
                .start_restream(cam, quality, &main, Some(&sub))
                .await
                .unwrap();
            assert_eq!(started.codec.as_deref(), Some("H264"), "{quality:?}");
            let restream = media.restream_url(cam, quality).unwrap();
            assert!(
                rtsp_frames(restream, 2).await > 0,
                "{quality:?} did not play"
            );
        }
        assert_eq!(
            proxy.over_limit.load(Ordering::SeqCst),
            0,
            "the camera refused a session"
        );
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_restream_plays_only_with_the_site_credentials() {
        use crate::RestreamCredentials;

        let dir = ScratchDir::new("reeflow-restream-auth");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let credentials = RestreamCredentials {
            username: "restream".into(),
            password: "s3cret".into(),
        };
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            rtsp_public_host: Some("127.0.0.1".into()),
            restream_credentials: Some(credentials.clone()),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        assert_eq!(media.restream_credentials(), Some(&credentials));
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert!(!restream.contains("s3cret"), "{restream}");

        assert_eq!(rtsp_frames(restream.clone(), 2).await, 0);
        let wrong = restream.replace("rtsp://", "rtsp://restream:guess@");
        assert_eq!(rtsp_frames(wrong, 2).await, 0);
        let with = restream.replace("rtsp://", "rtsp://restream:s3cret@");
        assert!(rtsp_frames(with, 3).await >= 10);
        media.shutdown().await.unwrap();
    }

    /// The app reaches RTSPS through a local TLS tunnel, so the URI it
    /// signs with Digest names the tunnel's host and port. The server must
    /// accept that.
    #[tokio::test]
    async fn digest_works_when_the_uri_names_a_local_tunnel() {
        use crate::RestreamCredentials;

        let dir = ScratchDir::new("reeflow-restream-tunnel");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.2:0".into(),
            rtsp_public_host: Some("127.0.0.2".into()),
            restream_credentials: Some(RestreamCredentials {
                username: "restream".into(),
                password: "s3cret".into(),
            }),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        let server = restream
            .strip_prefix("rtsp://")
            .and_then(|r| r.split('/').next())
            .unwrap()
            .to_owned();
        let path = restream.strip_prefix(&format!("rtsp://{server}")).unwrap();

        let tunnel = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tunnel_port = tunnel.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for client in tunnel.incoming().flatten() {
                let upstream = std::net::TcpStream::connect(&server).unwrap();
                for (mut from, mut to) in [
                    (client.try_clone().unwrap(), upstream.try_clone().unwrap()),
                    (upstream, client),
                ] {
                    std::thread::spawn(move || {
                        std::io::copy(&mut from, &mut to).ok();
                        to.shutdown(std::net::Shutdown::Both).ok();
                    });
                }
            }
        });

        let via_tunnel = format!("rtsp://restream:s3cret@127.0.0.1:{tunnel_port}{path}");
        assert!(rtsp_frames(via_tunnel, 3).await >= 10);
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_changed_reeflow_camera_url_is_used_at_once() {
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-url-change");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let old = CuttableProxy::new(tcp_camera());
        let new = CuttableProxy::new(tcp_camera());
        let old_url = format!("rtsp://127.0.0.1:{}/cam", old.port);
        let new_url = format!("rtsp://127.0.0.1:{}/cam", new.port);
        media
            .start_restream(cam, StreamQuality::Main, &old_url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert!(rtsp_frames(restream.clone(), 2).await > 0);

        media.set_stream_urls(cam, &new_url, None).await;
        let switched = async {
            while new.open.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), switched)
            .await
            .expect("the stream never dialed the new URL");
        assert!(rtsp_frames(restream, 3).await >= 10);
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_sub_restream_needs_a_sub_url_and_leaves_main_closed() {
        let dir = ScratchDir::new("reeflow-sub");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());

        assert!(media
            .start_restream(cam, StreamQuality::Sub, &url, None)
            .await
            .is_err());

        media
            .start_restream(cam, StreamQuality::Sub, &url, Some(&url))
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Sub).unwrap();
        assert!(restream.ends_with("/sub"), "{restream}");
        assert!(rtsp_frames(restream, 2).await > 0);
        assert!(!media.is_running(cam));

        media.stop_live(cam).await.unwrap();
        assert_eq!(media.restream_url(cam, StreamQuality::Sub), None);
    }

    /// A WebRTC session asking for a camera's sub stream opens it for live,
    /// and it closes once no session runs, while the held main stream stays.
    #[tokio::test]
    async fn a_live_stream_opens_for_a_webrtc_session_and_closes_without_sessions() {
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-webrtc-live");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let main = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        let sub = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.hold_live(cam, &main, Some(&sub)).await.unwrap();
        let live = media
            .start_live_sessions(
                crate::LiveConfig {
                    bind: "127.0.0.1:0".parse().unwrap(),
                    ..Default::default()
                },
                crate::LiveHosts {
                    access: std::sync::Arc::new(crate::AnySession),
                    audit: std::sync::Arc::new(vms_core::LogAuditSink),
                },
            )
            .await
            .unwrap();
        assert_eq!(live.sessions(), 0);
        let r = &media.reeflow;
        assert!(!r.is_open(cam, StreamQuality::Sub));

        assert!(r.live_stream(cam, StreamQuality::Sub).is_some());
        assert!(r.live_stream(Uuid::new_v4(), StreamQuality::Main).is_none());
        assert!(r.uses(cam, StreamQuality::Sub, crate::reeflow_media::Use::Live));
        r.sweep_live(Duration::ZERO, 1).await;
        assert!(r.is_open(cam, StreamQuality::Sub), "closed under a session");
        r.sweep_live(Duration::from_secs(60), 0).await;
        assert!(
            r.is_open(cam, StreamQuality::Sub),
            "closed within the grace"
        );
        r.sweep_live(Duration::ZERO, 0).await;
        assert!(!r.is_open(cam, StreamQuality::Sub));
        assert!(media.is_running(cam), "the held main stream closed");
        media.shutdown().await.unwrap();
    }

    /// An offered camera opens only when a session asks for it; a withdrawn
    /// one can't be asked for, but a withdraw leaves an open camera alone.
    #[tokio::test]
    async fn offered_cameras_open_on_demand_and_withdrawn_ones_do_not() {
        let dir = ScratchDir::new("reeflow-offer");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.offer_camera(cam, &url, None).await;
        let r = &media.reeflow;
        assert!(!r.is_open(cam, StreamQuality::Main));
        assert!(r.live_stream(cam, StreamQuality::Main).is_some());
        assert!(r.live_stream(cam, StreamQuality::Sub).is_none());
        media.withdraw_camera(cam);
        assert!(
            r.live_stream(cam, StreamQuality::Main).is_some(),
            "withdrawn while open"
        );
        r.sweep_live(std::time::Duration::ZERO, 0).await;
        media.withdraw_camera(cam);
        assert!(r.live_stream(cam, StreamQuality::Main).is_none());
        media.shutdown().await.unwrap();
    }

    /// Sessions opened on the API are held to their owner's role: both play
    /// live, but only a role with `recordings.read` gets the playback index.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn api_sessions_are_held_to_their_owners_role() {
        use reeflow::{LiveQuality, TestViewer, ViewerEvent};
        use std::time::{Duration, SystemTime};

        let dir = ScratchDir::new("reeflow-webrtc-roles");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.hold_live(cam, &url, None).await.unwrap();
        let roles = std::sync::Arc::new(crate::SessionRoles::default());
        let live = media
            .start_live_sessions(
                crate::LiveConfig {
                    bind: "127.0.0.1:0".parse().unwrap(),
                    ..Default::default()
                },
                crate::LiveHosts {
                    access: roles.clone(),
                    audit: std::sync::Arc::new(vms_core::LogAuditSink),
                },
            )
            .await
            .unwrap();
        let next = |rx: &std::sync::mpsc::Receiver<ViewerEvent>,
                    want: &dyn Fn(&ViewerEvent) -> bool| loop {
            let event = rx
                .recv_timeout(Duration::from_secs(15))
                .expect("no event within 15 s");
            if want(&event) {
                return event;
            }
        };
        for (session, role, may_play) in [("s-viewer", "viewer", true), ("s-none", "nobody", false)]
        {
            roles.insert(
                session,
                crate::SessionOwner {
                    user_id: Uuid::nil(),
                    roles: vec![role.into()],
                    sign_in: None,
                    issued_at: None,
                },
            );
            let (tx, rx) = std::sync::mpsc::channel();
            let viewer = TestViewer::new(crate::engine::running().unwrap(), 1, move |e| {
                let _ = tx.send(e);
            })
            .unwrap();
            let crate::Offered::Answer(sdp) = live
                .offer(session, viewer.offer().to_owned(), Vec::new(), None)
                .await
            else {
                panic!("{session}: not answered");
            };
            viewer.answer(&sdp).unwrap();
            next(&rx, &|e| matches!(e, ViewerEvent::Ready));
            let mid = viewer.mids()[0].clone();
            viewer
                .live_start(&cam.to_string(), LiveQuality::Auto, &mid)
                .unwrap();
            next(&rx, &|e| matches!(e, ViewerEvent::Video { .. }));

            let now = SystemTime::now();
            let req = viewer
                .index(&cam.to_string(), now - Duration::from_secs(60), now)
                .unwrap();
            let outcome = next(&rx, &|e| match e {
                ViewerEvent::Index { request, .. } | ViewerEvent::End { request, .. } => {
                    *request == req
                }
                ViewerEvent::Reply(r) => r.request == req,
                _ => false,
            });
            let denied = matches!(&outcome, ViewerEvent::Reply(r) if r.kind == "error");
            assert_eq!(!denied, may_play, "{session}: {outcome:?}");
            drop(viewer);
            live.close(session).await;
            assert_eq!(roles.owner(session), None, "{session} kept its owner");
        }
        media.shutdown().await.unwrap();
    }

    /// A viewer's `quality.set` may cap a mid's bitrate with `max_kbps`: a
    /// cap is taken and, under the camera's measured bitrate, leaves the mid
    /// on keyframes with reason `capped`; a cap of 0 is refused. Host ctl
    /// requests reach the handler and its replies reach the viewer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_ctl_takes_bitrate_caps_and_host_requests() {
        use reeflow::{LiveQuality, TestViewer, ViewerEvent};
        use std::time::Duration;

        let dir = ScratchDir::new("reeflow-webrtc-ctl");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.hold_live(cam, &url, None).await.unwrap();
        let live = media
            .start_live_sessions(
                crate::LiveConfig {
                    bind: "127.0.0.1:0".parse().unwrap(),
                    ..Default::default()
                },
                crate::LiveHosts {
                    access: std::sync::Arc::new(crate::AnySession),
                    audit: std::sync::Arc::new(vms_core::LogAuditSink),
                },
            )
            .await
            .unwrap();
        let (asked_tx, asked) = std::sync::mpsc::channel();
        assert!(live.on_ctl_request(Box::new(move |session, request| {
            let ours = request.contains(r#""type":"cameras.list""#);
            if ours {
                let _ = asked_tx.send((session.to_owned(), request.to_owned()));
            }
            ours
        })));
        let next = |rx: &std::sync::mpsc::Receiver<ViewerEvent>,
                    want: &dyn Fn(&ViewerEvent) -> bool| loop {
            let event = rx
                .recv_timeout(Duration::from_secs(20))
                .expect("no event within 20 s");
            if want(&event) {
                return event;
            }
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let viewer = TestViewer::new(crate::engine::running().unwrap(), 1, move |e| {
            let _ = tx.send(e);
        })
        .unwrap();
        let crate::Offered::Answer(sdp) = live
            .offer("s1", viewer.offer().to_owned(), Vec::new(), None)
            .await
        else {
            panic!("not answered");
        };
        viewer.answer(&sdp).unwrap();
        next(&rx, &|e| matches!(e, ViewerEvent::Ready));

        let list = r#"{"id":7,"type":"cameras.list","v":1,"after":null}"#;
        viewer.ctl(list).unwrap();
        let heard = asked.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(heard, ("s1".to_owned(), list.to_owned()));
        assert!(live.ctl_send(
            "s1",
            r#"{"id":7,"type":"cameras","v":1,"cameras":[],"next":null}"#
        ));
        next(
            &rx,
            &|e| matches!(e, ViewerEvent::Reply(r) if r.kind == "cameras" && r.request == 7),
        );
        assert!(!live.ctl_send("nosuch", "{}"));
        assert!(!live.ctl_send("s1", &format!(r#"{{"pad":"{}"}}"#, "a".repeat(16 * 1024))));

        let mid = viewer.mids()[0].clone();
        viewer
            .live_start(&cam.to_string(), LiveQuality::Auto, &mid)
            .unwrap();
        next(&rx, &|e| matches!(e, ViewerEvent::Video { .. }));
        let zero = format!(
            r#"{{"id":8,"type":"quality.set","v":1,"mid":"{mid}","quality":"main","max_kbps":0}}"#
        );
        viewer.ctl(&zero).unwrap();
        let refused = next(
            &rx,
            &|e| matches!(e, ViewerEvent::Reply(r) if r.request == 8),
        );
        assert!(
            matches!(&refused, ViewerEvent::Reply(r) if r.code.as_deref() == Some("bad_message")),
            "{refused:?}"
        );
        let capped = viewer
            .quality_set(&mid, LiveQuality::Main, Some(1))
            .unwrap();
        let state = next(
            &rx,
            &|e| matches!(e, ViewerEvent::Reply(r) if r.request == capped),
        );
        assert!(
            matches!(&state, ViewerEvent::Reply(r) if r.kind != "error"),
            "{state:?}"
        );
        next(
            &rx,
            &|e| matches!(e, ViewerEvent::Reply(r) if r.request == 0 && r.text.as_deref() == Some("capped")),
        );
        drop(viewer);
        live.close("s1").await;
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_reeflow_restream_of_an_unreachable_camera_fails_once_it_is_down_and_leaves_nothing_open(
    ) {
        use std::time::{Duration, Instant};

        let dir = ScratchDir::new("reeflow-unreachable");
        let (media, _live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let first = media
            .start_restream(cam, StreamQuality::Main, UNREACHABLE, None)
            .await
            .unwrap();
        assert!(!first.live);
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match media
                .start_restream(cam, StreamQuality::Main, UNREACHABLE, None)
                .await
            {
                Err(_) => break,
                Ok(_) => assert!(Instant::now() < deadline, "start never failed"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(!media.is_running(cam));
        assert_eq!(media.restream_url(cam, StreamQuality::Main), None);
    }

    /// A restream needs video before it starts, so it uses a test camera.
    async fn start_main_restream(media: &MediaManager, camera_id: Uuid) {
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media
            .start_restream(camera_id, StreamQuality::Main, &url, None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn release_closes_main_when_nothing_else_needs_it() {
        let dir = ScratchDir::new("release-closes-main");
        let media = manager(&dir);
        let cam = Uuid::new_v4();

        media.hold_live(cam, UNREACHABLE, None).await.unwrap();
        assert!(media.is_running(cam));

        media.release_live(cam).await;
        assert!(!media.is_running(cam));
    }

    #[tokio::test]
    async fn main_restream_keeps_main_open_after_release() {
        let dir = ScratchDir::new("restream-keeps-main");
        let media = manager(&dir);
        let cam = Uuid::new_v4();

        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.hold_live(cam, &url, None).await.unwrap();
        start_main_restream(&media, cam).await;

        media.release_live(cam).await;
        assert!(media.is_running(cam));

        media.stop_restream(cam, StreamQuality::Main).await;
        assert!(!media.is_running(cam));
    }

    #[tokio::test]
    async fn hold_keeps_main_open_after_restream_stops() {
        let dir = ScratchDir::new("hold-keeps-main");
        let media = manager(&dir);
        let cam = Uuid::new_v4();

        start_main_restream(&media, cam).await;
        media.hold_live(cam, UNREACHABLE, None).await.unwrap();

        media.stop_restream(cam, StreamQuality::Main).await;
        media.stop_recording(cam).await.unwrap();
        assert!(media.is_running(cam));
    }

    #[tokio::test]
    async fn stop_recording_closes_main_when_nothing_else_needs_it() {
        let dir = ScratchDir::new("stop-recording-closes-main");
        let media = manager(&dir);
        let cam = Uuid::new_v4();

        // The camera never answers, but its main stream stays open, retrying.
        media.start_recording(cam, UNREACHABLE, None).await.unwrap();
        assert!(media.is_running(cam));

        media.stop_recording(cam).await.unwrap();
        assert!(!media.is_running(cam));
    }

    #[tokio::test]
    async fn stop_live_clears_the_hold() {
        let dir = ScratchDir::new("stop-live-clears-hold");
        let media = manager(&dir);
        let cam = Uuid::new_v4();

        media.hold_live(cam, UNREACHABLE, None).await.unwrap();
        media.stop_live(cam).await.unwrap();

        start_main_restream(&media, cam).await;
        media.stop_restream(cam, StreamQuality::Main).await;
        assert!(!media.is_running(cam));
    }

    /// Forwards TCP connections to `target`. Every open connection is cut
    /// each time `cut` is called.
    struct CuttableProxy {
        port: u16,
        open: std::sync::Arc<std::sync::Mutex<Vec<std::net::TcpStream>>>,
        refusing: std::sync::Arc<std::sync::atomic::AtomicBool>,
        /// Connections closed at once because `limit` were already open.
        over_limit: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        /// Holds back what the camera sends, like a stalled network.
        paused: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl CuttableProxy {
        fn new(target: u16) -> Self {
            Self::limited(target, usize::MAX)
        }

        /// A proxy that, like many cameras, accepts at most `limit`
        /// connections at a time.
        fn limited(target: u16, limit: usize) -> Self {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            use std::sync::Arc;

            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let open = Arc::new(std::sync::Mutex::new(Vec::new()));
            let accepted = open.clone();
            let refusing = Arc::new(AtomicBool::new(false));
            let refuse = refusing.clone();
            let over_limit = Arc::new(AtomicUsize::new(0));
            let over = over_limit.clone();
            let live = Arc::new(AtomicUsize::new(0));
            let paused = Arc::new(AtomicBool::new(false));
            let pause = paused.clone();
            std::thread::spawn(move || {
                for client in listener.incoming().flatten() {
                    if refuse.load(Ordering::SeqCst) {
                        client.shutdown(std::net::Shutdown::Both).ok();
                        continue;
                    }
                    if live.load(Ordering::SeqCst) >= limit {
                        over.fetch_add(1, Ordering::SeqCst);
                        client.shutdown(std::net::Shutdown::Both).ok();
                        continue;
                    }
                    live.fetch_add(1, Ordering::SeqCst);
                    let server = std::net::TcpStream::connect(("127.0.0.1", target)).unwrap();
                    for (i, (from, to)) in [(&client, &server), (&server, &client)]
                        .into_iter()
                        .enumerate()
                    {
                        let mut from = from.try_clone().unwrap();
                        let mut to = to.try_clone().unwrap();
                        let live = live.clone();
                        let pause = pause.clone();
                        std::thread::spawn(move || {
                            use std::io::{Read, Write};
                            let mut buf = [0u8; 16 * 1024];
                            loop {
                                while i == 1 && pause.load(Ordering::SeqCst) {
                                    std::thread::sleep(std::time::Duration::from_millis(10));
                                }
                                match from.read(&mut buf) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => {
                                        if to.write_all(&buf[..n]).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            to.shutdown(std::net::Shutdown::Both).ok();
                            if i == 0 {
                                live.fetch_sub(1, Ordering::SeqCst);
                            }
                        });
                    }
                    accepted.lock().unwrap().extend([client, server]);
                }
            });
            Self {
                port,
                open,
                refusing,
                over_limit,
                paused,
            }
        }

        /// Holds back the camera's data for `ms`, then lets it through at once.
        async fn stall_ms(&self, ms: u64) {
            use std::sync::atomic::Ordering;
            self.paused.store(true, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            self.paused.store(false, Ordering::SeqCst);
        }

        /// Cuts every connection and closes new ones at once until `up`.
        fn down(&self) {
            self.refusing
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.cut();
        }

        fn up(&self) {
            self.refusing
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }

        fn cut(&self) {
            for stream in self.open.lock().unwrap().drain(..) {
                stream.shutdown(std::net::Shutdown::Both).ok();
            }
        }
    }

    /// Loops a 160x120 H.264 clip, 10 fps with a keyframe per second, over
    /// RTSP and returns its port. Any path is served.
    fn tcp_camera() -> u16 {
        tcp_camera_with("h264_160x120_4s.mp4")
    }

    /// Loops the fixture `name` over RTSP with reeflow's test camera, for the
    /// rest of the test run, and returns its port.
    fn tcp_camera_with(name: &str) -> u16 {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name);
        let engine = crate::engine::running().unwrap();
        let camera = reeflow::TestCamera::start(engine, &path, "127.0.0.1:0").unwrap();
        let port = url_port(camera.url());
        Box::leak(Box::new(camera));
        port
    }

    /// The port of an `rtsp://host:port/path` URL.
    fn url_port(url: &str) -> u16 {
        let authority = url.trim_start_matches("rtsp://").split('/').next().unwrap();
        authority.rsplit(':').next().unwrap().parse().unwrap()
    }

    /// Number of video frames in `path`, which must be a complete, readable MP4.
    fn mp4_frames(path: &str) -> u64 {
        reeflow::mp4_inspect(std::path::Path::new(path))
            .unwrap_or_else(|e| panic!("{path} is not readable: {e}"))
            .frames
    }

    /// Stopping a recording that is writing chunks closes the main pipeline
    /// once nothing else uses the camera.
    #[tokio::test(flavor = "multi_thread")]
    async fn stop_recording_closes_main_after_the_branch_detaches() {
        use std::time::Duration;
        use vms_core::RecordingChunkEvent;

        let dir = ScratchDir::new("stop-recording-detached");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());

        media.start_recording(cam, &url, None).await.unwrap();
        let opened = tokio::time::timeout(Duration::from_secs(15), chunk_rx.recv()).await;
        assert!(
            matches!(opened, Ok(Some(RecordingChunkEvent::Opened { .. }))),
            "no chunk opened: {opened:?}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;

        media.stop_recording(cam).await.unwrap();
        assert!(!media.is_recording(cam));
        assert!(!media.is_running(cam), "the main pipeline is still open");
    }

    /// Recording resumes after each camera disconnect, keeps rolling over to
    /// new chunks, and every chunk closes as a readable file.
    #[tokio::test(flavor = "multi_thread")]
    async fn recording_goes_on_through_camera_reconnects() {
        use std::collections::HashSet;
        use std::time::Duration;
        use vms_core::RecordingChunkEvent;

        let dir = ScratchDir::new("record-reconnect");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, mut live_rx) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            chunk_duration_secs: 4,
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);
        let session_secs = std::env::var("RECONNECT_SOAK_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(12);

        media.start_recording(cam, &url, None).await.unwrap();
        assert_eq!(live_rx.recv().await, Some(cam));
        tokio::time::sleep(Duration::from_secs(session_secs)).await;
        // reeflow redials the camera itself and recording goes on, so the
        // camera isn't announced live again.
        let mut sessions = Vec::new();
        for _ in 0..2 {
            proxy.cut();
            let mut events = Vec::new();
            while let Ok(event) = chunk_rx.try_recv() {
                events.push(event);
            }
            sessions.push(events);
            tokio::time::sleep(Duration::from_secs(session_secs)).await;
        }
        media.stop_recording(cam).await.unwrap();
        assert!(!media.is_running(cam), "the main pipeline is still open");
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut events = Vec::new();
        while let Ok(event) = chunk_rx.try_recv() {
            events.push(event);
        }
        sessions.push(events);
        assert!(
            live_rx.try_recv().is_err(),
            "the camera was announced live again"
        );

        // A chunk can span a reconnect, so the whole run is checked at once.
        let (mut opened, mut ended, mut closed) = (HashSet::new(), HashSet::new(), Vec::new());
        for event in sessions.iter().flatten() {
            match event {
                RecordingChunkEvent::Opened { file_path, .. } => {
                    opened.insert(file_path.clone());
                }
                RecordingChunkEvent::Closed { file_path, .. } => {
                    ended.insert(file_path.clone());
                    closed.push(file_path.clone());
                }
                RecordingChunkEvent::Discarded { file_path, .. } => {
                    ended.insert(file_path.clone());
                }
            }
        }
        assert_eq!(opened, ended, "a chunk was left open");
        assert!(closed.len() >= 6, "only {closed:?} closed");
        let frames: u64 = closed.iter().map(|path| mp4_frames(path)).sum();
        assert!(
            frames >= (3 * session_secs - 9) * 10,
            "recorded {frames} frames"
        );
    }

    #[tokio::test]
    async fn a_held_stream_reports_its_codec_and_size_once() {
        let dir = ScratchDir::new("reeflow-facts");
        let (media, _live_rx) = reeflow_manager(&dir);
        let mut facts = media.take_stream_facts().unwrap();
        assert!(media.take_stream_facts().is_none());
        let h264 = Uuid::new_v4();
        let h265 = Uuid::new_v4();
        let url = |name| format!("rtsp://127.0.0.1:{}/cam", tcp_camera_with(name));
        media
            .hold_live(h264, &url("h264_160x120_4s.mp4"), None)
            .await
            .unwrap();
        media
            .hold_live(h265, &url("h265_160x120_gop80.mp4"), None)
            .await
            .unwrap();

        let mut got = Vec::new();
        while got.len() < 2 {
            let f = tokio::time::timeout(std::time::Duration::from_secs(15), facts.recv())
                .await
                .unwrap()
                .unwrap();
            got.push((f.camera_id, f.quality, f.codec, f.width, f.height));
        }
        got.sort_by_key(|g| g.0 != h264);
        assert_eq!(
            got,
            vec![
                (h264, StreamQuality::Main, "H264".to_string(), 160, 120),
                (h265, StreamQuality::Main, "H265".to_string(), 160, 120),
            ]
        );
        // Later keyframes of the same session report nothing new.
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        assert!(facts.try_recv().is_err());
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_probe_reads_codec_and_size_and_reuses_an_open_stream() {
        use crate::ProbeError;
        let dir = ScratchDir::new("reeflow-probe");
        let (media, mut live_rx) = reeflow_manager(&dir);
        let secs = std::time::Duration::from_secs;
        let fresh = format!(
            "rtsp://127.0.0.1:{}/a",
            tcp_camera_with("h265_160x120_gop80.mp4")
        );
        let got = media.probe(&fresh, secs(10)).await.unwrap();
        assert_eq!(
            (got.codec.as_str(), got.width, got.height, got.shared),
            ("H265", 160, 120, false)
        );

        let cam = Uuid::new_v4();
        let held = format!("rtsp://127.0.0.1:{}/b", tcp_camera());
        media.hold_live(cam, &held, None).await.unwrap();
        tokio::time::timeout(secs(10), live_rx.recv())
            .await
            .unwrap();
        let got = media.probe(&held, secs(10)).await.unwrap();
        assert_eq!(
            (got.codec.as_str(), got.width, got.height, got.shared),
            ("H264", 160, 120, true)
        );
        assert!(media.is_running(cam), "the camera keeps its stream");

        match media.probe(UNREACHABLE, secs(5)).await {
            Err(ProbeError::Connect(_)) | Err(ProbeError::Timeout) => {}
            other => panic!("{other:?}"),
        }
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn an_event_picture_is_saved_while_the_camera_runs() {
        let dir = ScratchDir::new("reeflow-event-pic");
        let (media, mut live_rx) = reeflow_manager(&dir);
        let cam = Uuid::new_v4();
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());
        assert!(!media.save_event_snapshot(cam, first).await.unwrap());

        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media.hold_live(cam, &url, None).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), live_rx.recv())
            .await
            .unwrap();
        assert!(media.save_event_snapshot(cam, first).await.unwrap());
        assert!(media.save_event_snapshot(cam, second).await.unwrap());
        let a = std::fs::read(crate::event_snapshot::path(&dir.0, cam, first)).unwrap();
        let b = std::fs::read(crate::event_snapshot::path(&dir.0, cam, second)).unwrap();
        assert_eq!(&a[..2], &[0xFF, 0xD8], "a JPEG");
        assert_eq!(a, b, "the second event reuses the first picture");
        media.shutdown().await.unwrap();
    }

    /// The restream serves RTSPS with the certificate it is given. As an
    /// `rtsps://` source it is read only with that certificate's pin, which
    /// is also what pinning on first use reads.
    #[tokio::test]
    async fn the_restream_serves_rtsps_and_sources_need_the_right_pin() {
        use crate::camera_tls::{fetch_fingerprint, fingerprint, with_pin};
        use std::time::Duration;

        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let pin = fingerprint(cert.der());
        let dir = ScratchDir::new("reeflow-restream-rtsps");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            restream_tls: Some(crate::RestreamTls {
                fingerprint_sha256: pin.clone(),
                allow_outside: false,
                cert_pem: cert.pem(),
                key_pem: key.serialize_pem(),
            }),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let url = format!("rtsp://127.0.0.1:{}/cam", tcp_camera());
        media
            .start_restream(cam, StreamQuality::Main, &url, None)
            .await
            .unwrap();
        let restream = media.restream_url(cam, StreamQuality::Main).unwrap();
        assert!(restream.starts_with("rtsps://"), "{restream}");

        let seen = fetch_fingerprint(&restream, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(seen, pin);
        assert!(rtsp_frames(with_pin(&restream, &pin), 3).await >= 10);
        let wrong = format!("{}00", &pin[..pin.len() - 2]);
        assert_eq!(rtsp_frames(with_pin(&restream, &wrong), 2).await, 0);
        assert_eq!(
            rtsp_frames(restream.clone(), 2).await,
            0,
            "unpinned self-signed"
        );
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_restream_certificate_that_does_not_match_its_fingerprint_is_refused() {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let dir = ScratchDir::new("reeflow-restream-rtsps-bad");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            restream_tls: Some(crate::RestreamTls {
                fingerprint_sha256: "00:11".into(),
                allow_outside: false,
                cert_pem: cert.pem(),
                key_pem: key.serialize_pem(),
            }),
            ..Default::default()
        };
        assert!(MediaManager::new(config, event_tx, chunk_tx, live_tx).is_err());
    }
}
