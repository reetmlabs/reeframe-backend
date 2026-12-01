use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use gstreamer::prelude::*;

use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::event::Event;
use vms_core::{RecordingChunkEvent, VmsError};

use crate::camera_stream;
use crate::camera_stream::{build_camera_stream, spawn_monitor, ChunkNaming};
use crate::motion::MotionMode;
use crate::motion_branch::{self, MotionHandle};
use crate::restream::{RestreamServer, StreamQuality};
use crate::ring_buffer::RingBuffer;
use crate::ring_buffer_branch;
use crate::sub_stream::{build_sub_stream, spawn_sub_monitor};
use crate::thumbnail_branch::{self, ThumbnailHandle};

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
    /// Threads that handle RTSP restream clients (default: 4).
    pub rtsp_client_threads: u16,
    /// Minimum spacing between timeline thumbnail captures, in seconds
    /// (default: 30).
    pub thumbnail_interval_secs: u64,
    /// How long a camera pipeline may receive no data before it is restarted
    /// (default: 20 s).
    pub stall_timeout: Duration,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            recording_dir: PathBuf::from("/var/lib/reeframe/recordings"),
            chunk_duration_secs: 300,
            rtsp_bind: "0.0.0.0:8554".into(),
            rtsp_public_host: None,
            rtsp_public_port: None,
            rtsp_client_threads: 4,
            thumbnail_interval_secs: 30,
            stall_timeout: Duration::from_secs(20),
        }
    }
}

// -- Internal per-camera handle --

struct CameraHandle {
    /// Keeps the pipeline alive alongside the monitor task.
    #[allow(dead_code)]
    pipeline: gstreamer::Pipeline,
    /// The RTSP source URL this camera was started with.
    rtsp_url: String,
    /// The camera's sub stream, opened only once analytics or a sub restream
    /// need it.
    sub_rtsp_url: Option<String>,
    /// Send `()` to ask the monitor task to shut down cleanly.
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
    /// Join handle for the bus-monitor / reconnect task.
    task: tokio::task::JoinHandle<()>,
    /// Shared with the monitor task, so `start_recording`/`stop_recording`
    /// use the same `ChunkNaming` state the monitor refreshes on reconnect.
    naming: Arc<ChunkNaming>,
}

/// A camera's optional sub-stream pipeline (`rtspsrc -> [depay|parse] -> tee`,
/// no recording branch). See `sub_stream.rs`.
struct SubStreamHandle {
    pipeline: gstreamer::Pipeline,
    /// The RTSP source URL this sub-stream was started with, used when a
    /// sub-quality restream has to probe the codec.
    sub_rtsp_url: String,
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

/// Name of the main pipeline's tee element for a camera.
fn main_tee_name(camera_id: Uuid) -> String {
    format!("cam_{}_tee", camera_id.as_simple())
}

/// Name of the sub-stream pipeline's tee element for a camera.
fn sub_tee_name(camera_id: Uuid) -> String {
    format!("cam_{}_subtee", camera_id.as_simple())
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

/// Manages per-camera GStreamer pipelines.
///
/// Each started camera gets one live pipeline:
/// `rtspsrc -> [depay] -> [parse] -> tee`, with the codec elements picked from
/// the SDP.
///
/// Recording is a `queue -> splitmuxsink` branch on the tee, attached by
/// [`start_recording`](Self::start_recording) and removed by
/// [`stop_recording`](Self::stop_recording). The restream, ring buffer, motion
/// detection and thumbnail capture tap the same tee. Going live never implies
/// recording.
///
/// The main pipeline stays open only while something needs it: recording, the
/// main restream, a ring buffer, or a hold from [`hold_live`](Self::hold_live).
/// Once the last of those goes away it closes, so an idle camera doesn't keep
/// a high-bitrate connection (and one of its few RTSP sessions) open.
///
/// A background tokio task watches the GStreamer bus for errors and EOS and
/// reconnects with exponential backoff (2 s to 60 s).
pub struct MediaManager {
    config: MediaConfig,
    cameras: Mutex<HashMap<Uuid, CameraHandle>>,
    /// Per-camera lock held while starting the main pipeline and attaching a
    /// branch, and while deciding to close it, so a close can't race a start
    /// that is about to use the pipeline. Per camera because a start can wait
    /// seconds for the codec.
    main_locks: Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>,
    /// Cameras held open by [`hold_live`](Self::hold_live).
    held: Mutex<HashSet<Uuid>>,
    /// Cameras with a ring buffer attached. Tracked here because the branch
    /// detaches asynchronously, so the pipeline graph can't be asked.
    ring_buffers: Mutex<HashSet<Uuid>>,
    /// Per-camera sub-stream pipeline. Exists only while the camera has a
    /// configured sub-stream and a sub restream or analytics branch uses it.
    sub_streams: Mutex<HashMap<Uuid, SubStreamHandle>>,
    restream: Arc<RestreamServer>,
    /// Sender used to publish `Event`s (motion, scene-change, tamper,
    /// signal-loss) produced by [`motion_branch`] onto the daemon's
    /// event-bus bridge.
    event_tx: mpsc::UnboundedSender<Event>,
    /// Sender used to publish `RecordingChunkEvent`s as `splitmuxsink`
    /// opens/closes each chunk, for whichever task actually has DB access
    /// to turn them into `recordings` rows.
    chunk_event_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
    /// Sends the camera's ID each time its main pipeline reaches `Playing`,
    /// both when the main pipeline starts and on every successful
    /// reconnect. The task with DB access uses it to re-apply persisted
    /// recording intent; this crate has no `vms-db` dependency.
    pipeline_live_tx: mpsc::UnboundedSender<Uuid>,
    motion: Mutex<HashMap<Uuid, MotionHandle>>,
    /// Each camera's `motion_detection_enabled`. A camera missing here counts
    /// as disabled (see `motion_wanted`).
    motion_enabled: Mutex<HashMap<Uuid, bool>>,
    /// Cameras a pipeline needs motion events from, which keeps motion
    /// running even when the camera's own switch is off.
    motion_required: Mutex<HashSet<Uuid>>,
    /// Each camera's motion detection mode. A camera missing here uses the
    /// default.
    motion_modes: Mutex<HashMap<Uuid, MotionMode>>,
    thumbnails: Mutex<HashMap<Uuid, ThumbnailHandle>>,
    /// Each camera's `thumbnails_enabled`. A camera missing here counts as
    /// disabled, matching the column default.
    thumbnails_enabled: Mutex<HashMap<Uuid, bool>>,
}

impl MediaManager {
    /// Create a new `MediaManager`, initialise GStreamer and reject a leaking gst-libav.
    ///
    /// `gstreamer::init()` is idempotent, so this is safe to call more than
    /// once.
    ///
    /// `event_tx` receives motion, scene-change and tamper events; it is the
    /// same channel `vms-sources` adapters publish onto, bridged to the
    /// `EventBus` in `main.rs`. `chunk_event_tx` carries recording-chunk
    /// lifecycle events and `pipeline_live_tx` announces pipelines coming up.
    /// The channels keep this crate free of `vms-db`/`vms-engine` dependencies.
    pub fn new(
        config: MediaConfig,
        event_tx: mpsc::UnboundedSender<Event>,
        chunk_event_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
        pipeline_live_tx: mpsc::UnboundedSender<Uuid>,
    ) -> Result<Self, VmsError> {
        gstreamer::init().map_err(|e| VmsError::Media(format!("GStreamer init failed: {e}")))?;
        crate::plugin_check::check_installed_libav()?;
        std::fs::create_dir_all(&config.recording_dir)?;
        cleanup_stale_tmp_files(&config.recording_dir);
        let restream = Arc::new(RestreamServer::new(
            &config.rtsp_bind,
            config.rtsp_public_host.clone(),
            config.rtsp_public_port,
            config.rtsp_client_threads,
        )?);
        Ok(Self {
            config,
            cameras: Mutex::new(HashMap::new()),
            main_locks: Mutex::new(HashMap::new()),
            held: Mutex::new(HashSet::new()),
            ring_buffers: Mutex::new(HashSet::new()),
            sub_streams: Mutex::new(HashMap::new()),
            restream,
            event_tx,
            chunk_event_tx,
            pipeline_live_tx,
            motion: Mutex::new(HashMap::new()),
            motion_enabled: Mutex::new(HashMap::new()),
            motion_required: Mutex::new(HashSet::new()),
            motion_modes: Mutex::new(HashMap::new()),
            thumbnails: Mutex::new(HashMap::new()),
            thumbnails_enabled: Mutex::new(HashMap::new()),
        })
    }

    /// Keep the camera's main live pipeline (`rtspsrc -> tee`, no recording)
    /// open, starting it if needed, until [`release_live`](Self::release_live).
    /// For automation pipelines that use the camera. Use
    /// [`start_recording`](Self::start_recording) to record.
    ///
    /// `sub_rtsp_url` is the camera's low-resolution sub stream, if it has
    /// one (credentials already in the URL, same as `rtsp_url`). It is only
    /// opened when motion detection, thumbnails or a sub restream need it, so a
    /// camera that just records holds a single connection. Analytics fall
    /// back to the main stream when there is no sub stream or it fails to
    /// start.
    pub async fn hold_live(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<(), VmsError> {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        self.start_main(camera_id, rtsp_url, sub_rtsp_url).await?;
        self.held.lock().unwrap().insert(camera_id);
        Ok(())
    }

    /// Undo [`hold_live`](Self::hold_live), closing the main pipeline if
    /// nothing else needs it.
    pub async fn release_live(&self, camera_id: Uuid) {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        self.held.lock().unwrap().remove(&camera_id);
        self.close_main_if_unused(camera_id).await;
    }

    fn main_lock(&self, camera_id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        self.main_locks
            .lock()
            .unwrap()
            .entry(camera_id)
            .or_default()
            .clone()
    }

    /// Start the main pipeline if it isn't running. The caller holds the
    /// camera's `main_lock`.
    async fn start_main(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<(), VmsError> {
        {
            if self.cameras.lock().unwrap().contains_key(&camera_id) {
                return Ok(());
            }

            let (pipeline, naming) = build_camera_stream(camera_id, rtsp_url)?;

            pipeline
                .set_state(gstreamer::State::Playing)
                .map_err(|e| VmsError::Media(format!("start pipeline {camera_id}: {e}")))?;

            let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
            let task = spawn_monitor(
                camera_id,
                pipeline.clone(),
                naming.clone(),
                self.config.recording_dir.clone(),
                self.config.chunk_duration_secs,
                self.config.stall_timeout,
                self.chunk_event_tx.clone(),
                self.pipeline_live_tx.clone(),
                shutdown_rx,
            );

            self.cameras.lock().unwrap().insert(
                camera_id,
                CameraHandle {
                    pipeline,
                    rtsp_url: rtsp_url.to_owned(),
                    sub_rtsp_url: sub_rtsp_url.map(str::to_owned),
                    shutdown_tx,
                    task,
                    naming,
                },
            );
            // Only after the camera is registered: listeners (recording intent)
            // call back into `start_recording`, which must find it running.
            let _ = self.pipeline_live_tx.send(camera_id);
        }

        tracing::info!(camera_id = %camera_id, rtsp_url, "Live pipeline started");
        self.reconcile_analytics(camera_id).await;
        Ok(())
    }

    /// Start recording for a camera: ensures the live pipeline is running
    /// (starting it if not), then attaches the recording branch
    /// (`queue -> splitmuxsink`) to its tee. No-op if already recording.
    pub async fn start_recording(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) -> Result<(), VmsError> {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        self.start_main(camera_id, rtsp_url, sub_rtsp_url).await?;

        let (pipeline, naming) = {
            let cameras = self.cameras.lock().unwrap();
            let h = cameras
                .get(&camera_id)
                .ok_or_else(|| VmsError::Media(format!("camera {camera_id} is not running")))?;
            (h.pipeline.clone(), h.naming.clone())
        };

        // Wait for the codec elements to link into the tee first. If the
        // recording branch attaches earlier, `splitmuxsink` can link ahead
        // of them and the video link fails for good.
        camera_stream::wait_for_codec_wired(&pipeline, camera_id).await?;

        camera_stream::attach_recording_branch(
            camera_id,
            &pipeline,
            &naming,
            &self.chunk_event_tx,
            &self.config.recording_dir,
            self.config.chunk_duration_secs,
        )?;

        tracing::info!(camera_id = %camera_id, "Recording started");
        self.reconcile_analytics(camera_id).await;
        Ok(())
    }

    /// Stop recording for a camera by detaching the recording branch, then
    /// close the main pipeline if nothing else needs it. Waits for the branch
    /// to leave the pipeline first, holding the camera's `main_lock` so
    /// nothing attaches in between. No-op if the camera is not recording or
    /// not live.
    pub async fn stop_recording(&self, camera_id: Uuid) -> Result<(), VmsError> {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        let Some((pipeline, naming)) = self
            .cameras
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(|h| (h.pipeline.clone(), h.naming.clone()))
        else {
            return Ok(());
        };
        if let Some(detached) =
            camera_stream::detach_recording_branch(camera_id, &pipeline, &naming)?
        {
            detached.await.ok();
        }
        tracing::info!(camera_id = %camera_id, "Recording stopped");
        self.reconcile_analytics(camera_id).await;
        self.close_main_if_unused(camera_id).await;
        Ok(())
    }

    /// Return `true` if a recording branch is currently attached for `camera_id`.
    pub fn is_recording(&self, camera_id: Uuid) -> bool {
        self.cameras
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(|h| camera_stream::is_recording_attached(camera_id, &h.pipeline))
            .unwrap_or(false)
    }

    /// Start an RTSP restream mount for a camera, bridged from the main pipeline
    /// for [`StreamQuality::Main`] or the sub-stream pipeline for
    /// [`StreamQuality::Sub`]. The needed pipeline is started on demand if it
    /// is not running. The restream itself never opens another connection to
    /// the camera.
    ///
    /// `rtsp_url`/`sub_rtsp_url` are only used to start a pipeline that is
    /// not running yet. `StreamQuality::Sub` needs `sub_rtsp_url` the first
    /// time it is requested for a camera.
    ///
    /// With `cached_codec` set, the codec probe is skipped. Otherwise a short
    /// separate connection probes the stream, which can take up to 10 s.
    /// Returns the codec in use so the caller can persist it. Main and sub
    /// streams are assumed to share one encoding, matching the camera's
    /// single `codec` DB column.
    pub async fn start_restream(
        &self,
        camera_id: Uuid,
        quality: StreamQuality,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
        cached_codec: Option<&str>,
    ) -> Result<String, VmsError> {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        if self.restream.is_restreaming(camera_id, quality) {
            return Ok(self.restream.codec(camera_id, quality).unwrap_or_default());
        }

        let (pipeline, tee_name, probe_url) = match quality {
            StreamQuality::Main => {
                self.start_main(camera_id, rtsp_url, sub_rtsp_url).await?;
                let cameras = self.cameras.lock().unwrap();
                let h = cameras
                    .get(&camera_id)
                    .expect("start_main just inserted this camera");
                (
                    h.pipeline.clone(),
                    main_tee_name(camera_id),
                    h.rtsp_url.clone(),
                )
            }
            StreamQuality::Sub => {
                if !self.sub_streams.lock().unwrap().contains_key(&camera_id) {
                    let sub_url = sub_rtsp_url.ok_or_else(|| {
                        VmsError::Media(format!(
                            "camera {camera_id} has no sub-stream configured, cannot start sub restream"
                        ))
                    })?;
                    self.start_sub_stream(camera_id, sub_url)?;
                }
                let subs = self.sub_streams.lock().unwrap();
                let h = subs
                    .get(&camera_id)
                    .expect("start_sub_stream just inserted this camera");
                (
                    h.pipeline.clone(),
                    sub_tee_name(camera_id),
                    h.sub_rtsp_url.clone(),
                )
            }
        };

        let codec = match cached_codec {
            Some(c) => c.to_owned(),
            None => crate::restream::probe_codec(&probe_url).await?,
        };

        self.restream
            .start_restream(camera_id, quality, &pipeline, &tee_name, &codec)?;
        self.reconcile_analytics(camera_id).await;
        Ok(codec)
    }

    /// Stop an RTSP restream mount for a camera/quality, then close the sub
    /// stream and main pipeline if nothing else uses them. No-op if not
    /// restreaming.
    pub async fn stop_restream(&self, camera_id: Uuid, quality: StreamQuality) {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        self.detach_restream(camera_id, quality);
        self.reconcile_analytics(camera_id).await;
        self.close_main_if_unused(camera_id).await;
    }

    fn detach_restream(&self, camera_id: Uuid, quality: StreamQuality) {
        let pipeline = match quality {
            StreamQuality::Main => self
                .cameras
                .lock()
                .unwrap()
                .get(&camera_id)
                .map(|h| h.pipeline.clone()),
            StreamQuality::Sub => self
                .sub_streams
                .lock()
                .unwrap()
                .get(&camera_id)
                .map(|h| h.pipeline.clone()),
        };
        let Some(pipeline) = pipeline else {
            return;
        };
        self.restream.stop_restream(camera_id, quality, &pipeline);
    }

    /// Stop the live pipeline for a camera, along with its recording branch,
    /// sub-stream pipeline, analytics branches and restream mounts.
    ///
    /// Analytics and restreams are detached first, while both pipelines are
    /// still `Playing`, so their blocking pad probes can fire. Then the
    /// sub-stream pipeline is stopped, then the main one. The recording
    /// branch needs no separate detach because the whole pipeline goes to
    /// `Null`.
    pub async fn stop_live(&self, camera_id: Uuid) -> Result<(), VmsError> {
        let lock = self.main_lock(camera_id);
        let _guard = lock.lock().await;
        self.held.lock().unwrap().remove(&camera_id);
        self.ring_buffers.lock().unwrap().remove(&camera_id);
        self.stop_motion_detection(camera_id).await;
        self.stop_thumbnail_capture(camera_id).await;
        self.detach_restream(camera_id, StreamQuality::Main);
        self.detach_restream(camera_id, StreamQuality::Sub);
        self.stop_sub_stream(camera_id).await;

        let handle = self.cameras.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            let _ = h.shutdown_tx.send(());
            h.task.await.ok();
            tracing::info!(camera_id = %camera_id, "Live pipeline stopped");
        }

        Ok(())
    }

    /// Stop all pipelines, analytics branches and restream mounts, and wait for
    /// the monitor and analyzer tasks to exit.
    pub async fn shutdown(&self) -> Result<(), VmsError> {
        let motion_handles: Vec<MotionHandle> = {
            let mut motion = self.motion.lock().unwrap();
            motion.drain().map(|(_, h)| h).collect()
        };
        for h in motion_handles {
            h.stop().await;
        }

        let thumbnail_handles: Vec<ThumbnailHandle> = {
            let mut thumbnails = self.thumbnails.lock().unwrap();
            thumbnails.drain().map(|(_, h)| h).collect()
        };
        for h in thumbnail_handles {
            h.stop().await;
        }

        // Restream mounts must be torn down before the pipelines they're
        // bridged from.
        let camera_ids: Vec<Uuid> = self.cameras.lock().unwrap().keys().copied().collect();
        for id in camera_ids {
            self.detach_restream(id, StreamQuality::Main);
            self.detach_restream(id, StreamQuality::Sub);
        }

        let sub_handles: Vec<(Uuid, SubStreamHandle)> = {
            let mut subs = self.sub_streams.lock().unwrap();
            subs.drain().collect()
        };
        for (_, h) in sub_handles {
            let _ = h.shutdown_tx.send(());
            h.task.await.ok();
        }

        let handles: Vec<(Uuid, CameraHandle)> = {
            let mut cameras = self.cameras.lock().unwrap();
            cameras.drain().collect()
        };
        for (_id, h) in handles {
            let _ = h.shutdown_tx.send(());
            h.task.await.ok();
        }

        tracing::info!("MediaManager shutdown complete");
        Ok(())
    }

    /// Close the main pipeline if it is running and nothing needs it: no
    /// recording, main restream, ring buffer or hold. Analytics on its tee
    /// move to the sub stream if a sub restream keeps that open, and stop
    /// otherwise. The caller holds the camera's `main_lock`.
    async fn close_main_if_unused(&self, camera_id: Uuid) {
        let Some(main) = self
            .cameras
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(|h| h.pipeline.clone())
        else {
            return;
        };
        let needed = self.held.lock().unwrap().contains(&camera_id)
            || self.ring_buffers.lock().unwrap().contains(&camera_id)
            || self.restream.is_restreaming(camera_id, StreamQuality::Main)
            || camera_stream::is_recording_attached(camera_id, &main);
        if needed {
            return;
        }

        // Detach while the pipeline is still `Playing`, so their blocking pad
        // probes can fire.
        let motion_on_main = self
            .motion
            .lock()
            .unwrap()
            .get(&camera_id)
            .is_some_and(|h| h.pipeline() == &main);
        if motion_on_main {
            self.stop_motion_detection(camera_id).await;
        }
        let thumbnails_on_main = self
            .thumbnails
            .lock()
            .unwrap()
            .get(&camera_id)
            .is_some_and(|h| h.pipeline() == &main);
        if thumbnails_on_main {
            self.stop_thumbnail_capture(camera_id).await;
        }

        let handle = self.cameras.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            let _ = h.shutdown_tx.send(());
            h.task.await.ok();
            tracing::info!(camera_id = %camera_id, "Main stream closed, nothing uses it");
        }
        self.reconcile_analytics(camera_id).await;
    }

    /// Start the camera's sub-stream pipeline if it is not running, and
    /// return its `Pipeline` so the caller can attach a branch.
    fn start_sub_stream(
        &self,
        camera_id: Uuid,
        sub_rtsp_url: &str,
    ) -> Result<gstreamer::Pipeline, VmsError> {
        {
            let subs = self.sub_streams.lock().unwrap();
            if let Some(h) = subs.get(&camera_id) {
                return Ok(h.pipeline.clone());
            }
        }

        let pipeline = build_sub_stream(camera_id, sub_rtsp_url)?;
        pipeline
            .set_state(gstreamer::State::Playing)
            .map_err(|e| VmsError::Media(format!("start sub-stream {camera_id}: {e}")))?;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let task = spawn_sub_monitor(
            camera_id,
            pipeline.clone(),
            self.config.stall_timeout,
            shutdown_rx,
        );

        self.sub_streams.lock().unwrap().insert(
            camera_id,
            SubStreamHandle {
                pipeline: pipeline.clone(),
                sub_rtsp_url: sub_rtsp_url.to_owned(),
                shutdown_tx,
                task,
            },
        );

        tracing::info!(camera_id = %camera_id, sub_rtsp_url, "Sub-stream pipeline started");
        Ok(pipeline)
    }

    /// Stop the camera's sub-stream pipeline. No-op if none is running.
    async fn stop_sub_stream(&self, camera_id: Uuid) {
        let handle = self.sub_streams.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            let _ = h.shutdown_tx.send(());
            h.task.await.ok();
            tracing::info!(camera_id = %camera_id, "Sub-stream pipeline stopped");
        }
    }

    /// Point a running camera at new stream URLs. The main pipeline
    /// reconnects to its new URL through the normal reconnect path, which
    /// keeps every branch attached. A changed sub stream is closed along
    /// with its restream and analytics, and reopened by whatever still needs it.
    pub async fn set_stream_urls(
        &self,
        camera_id: Uuid,
        rtsp_url: &str,
        sub_rtsp_url: Option<&str>,
    ) {
        let (pipeline, main_changed, sub_changed) = {
            let mut cameras = self.cameras.lock().unwrap();
            let Some(h) = cameras.get_mut(&camera_id) else {
                return;
            };
            let main_changed = h.rtsp_url != rtsp_url;
            let sub_changed = h.sub_rtsp_url.as_deref() != sub_rtsp_url;
            h.rtsp_url = rtsp_url.to_owned();
            h.sub_rtsp_url = sub_rtsp_url.map(str::to_owned);
            (h.pipeline.clone(), main_changed, sub_changed)
        };

        if main_changed {
            if let Some(src) = pipeline.by_name(&format!("cam_{}_src", camera_id.as_simple())) {
                src.set_property("location", rtsp_url);
                // The monitor treats EOS as a dropped stream and reconnects.
                let _ = pipeline.post_message(gstreamer::message::Eos::new());
                tracing::info!(camera_id = %camera_id, "Main stream URL changed, reconnecting");
            }
        }
        if sub_changed {
            self.stop_motion_detection(camera_id).await;
            self.stop_thumbnail_capture(camera_id).await;
            self.detach_restream(camera_id, StreamQuality::Sub);
            self.stop_sub_stream(camera_id).await;
            self.reconcile_analytics(camera_id).await;
        }
    }

    /// Apply a camera's `motion_detection_enabled` setting, attaching or
    /// detaching its motion branch right away if the camera is live.
    pub async fn set_motion_detection_enabled(&self, camera_id: Uuid, enabled: bool) {
        self.motion_enabled
            .lock()
            .unwrap()
            .insert(camera_id, enabled);
        self.reconcile_analytics(camera_id).await;
    }

    /// Apply a camera's motion detection mode. A running motion branch is
    /// rebuilt in the new mode while the camera's streams keep running.
    pub async fn set_motion_detection_mode(&self, camera_id: Uuid, mode: MotionMode) {
        let previous = self.motion_modes.lock().unwrap().insert(camera_id, mode);
        if previous.unwrap_or_default() == mode {
            return;
        }
        let handle = self.motion.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            h.stop_and_wait_for_removal().await;
            tracing::info!(camera_id = %camera_id, ?mode, "Rebuilding motion detection branch");
            self.reconcile_analytics(camera_id).await;
        }
    }

    /// The motion detection mode in use for a camera, or `None` while motion
    /// detection is not running.
    pub fn effective_motion_mode(&self, camera_id: Uuid) -> Option<MotionMode> {
        self.motion
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(MotionHandle::effective_mode)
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

    /// Attach or detach motion detection and thumbnail capture to match what
    /// the camera currently needs, opening the sub stream for them when the
    /// camera has one and closing it once nothing uses it. Does nothing for
    /// a camera with no pipeline running.
    async fn reconcile_analytics(&self, camera_id: Uuid) {
        // A camera with neither a main pipeline nor a sub restream is idle, and
        // analytics alone don't keep its sub stream open.
        let live = self.is_running(camera_id)
            || self.restream.is_restreaming(camera_id, StreamQuality::Sub);
        let motion = live && self.motion_wanted(camera_id);
        let thumbnails = live && self.thumbnails_wanted(camera_id);
        if !motion {
            self.stop_motion_detection(camera_id).await;
        }
        if !thumbnails {
            self.stop_thumbnail_capture(camera_id).await;
        }

        if motion || thumbnails {
            if let Some((pipeline, tee_name)) = self.analytics_tee(camera_id) {
                if motion {
                    if let Err(e) = self.start_motion_detection(camera_id, &pipeline, &tee_name) {
                        tracing::warn!(camera_id = %camera_id, error = %e, "Failed to start motion detection");
                    }
                }
                if thumbnails {
                    if let Err(e) = self.start_thumbnail_capture(camera_id, &pipeline, &tee_name) {
                        tracing::warn!(camera_id = %camera_id, error = %e, "Failed to start thumbnail capture");
                    }
                }
            }
        }

        if !self.sub_stream_in_use(camera_id) {
            self.stop_sub_stream(camera_id).await;
        }
    }

    /// The tee analytics attach to: the sub stream's, opening it when the
    /// camera has one, otherwise the main pipeline's.
    fn analytics_tee(&self, camera_id: Uuid) -> Option<(gstreamer::Pipeline, String)> {
        if let Some(h) = self.sub_streams.lock().unwrap().get(&camera_id) {
            return Some((h.pipeline.clone(), sub_tee_name(camera_id)));
        }
        let (main, sub_url) = {
            let cameras = self.cameras.lock().unwrap();
            let h = cameras.get(&camera_id)?;
            (h.pipeline.clone(), h.sub_rtsp_url.clone())
        };
        if let Some(sub_url) = sub_url {
            match self.start_sub_stream(camera_id, &sub_url) {
                Ok(sub) => return Some((sub, sub_tee_name(camera_id))),
                Err(e) => tracing::warn!(
                    camera_id = %camera_id,
                    error = %e,
                    "Failed to start sub-stream, analytics will use the main stream",
                ),
            }
        }
        Some((main, main_tee_name(camera_id)))
    }

    /// Whether the sub stream still has a consumer: its restream, or an
    /// analytics branch attached to it.
    fn sub_stream_in_use(&self, camera_id: Uuid) -> bool {
        let Some(sub) = self
            .sub_streams
            .lock()
            .unwrap()
            .get(&camera_id)
            .map(|h| h.pipeline.clone())
        else {
            return false;
        };
        self.restream.is_restreaming(camera_id, StreamQuality::Sub)
            || self
                .motion
                .lock()
                .unwrap()
                .get(&camera_id)
                .is_some_and(|h| h.pipeline() == &sub)
            || self
                .thumbnails
                .lock()
                .unwrap()
                .get(&camera_id)
                .is_some_and(|h| h.pipeline() == &sub)
    }

    /// Attach the motion/scene-change/tamper detection branch to
    /// `tee_name`'s tee on `pipeline`. No-op if one is already running for
    /// this camera.
    fn start_motion_detection(
        &self,
        camera_id: Uuid,
        pipeline: &gstreamer::Pipeline,
        tee_name: &str,
    ) -> Result<(), VmsError> {
        {
            let motion = self.motion.lock().unwrap();
            if motion.contains_key(&camera_id) {
                return Ok(());
            }
        }
        let handle = motion_branch::attach(
            pipeline,
            tee_name,
            camera_id,
            self.motion_modes
                .lock()
                .unwrap()
                .get(&camera_id)
                .copied()
                .unwrap_or_default(),
            self.event_tx.clone(),
        )?;
        self.motion.lock().unwrap().insert(camera_id, handle);
        Ok(())
    }

    /// Stop the motion-detection branch for a camera. No-op if none is running.
    async fn stop_motion_detection(&self, camera_id: Uuid) {
        let handle = self.motion.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            h.stop().await;
            tracing::info!(camera_id = %camera_id, "Motion detection branch stopped");
        }
    }

    /// Attach the periodic thumbnail-capture branch to `tee_name`'s tee on
    /// `pipeline`. No-op if one is already running for this camera.
    fn start_thumbnail_capture(
        &self,
        camera_id: Uuid,
        pipeline: &gstreamer::Pipeline,
        tee_name: &str,
    ) -> Result<(), VmsError> {
        {
            let thumbnails = self.thumbnails.lock().unwrap();
            if thumbnails.contains_key(&camera_id) {
                return Ok(());
            }
        }
        let handle = thumbnail_branch::attach(
            pipeline,
            tee_name,
            camera_id,
            self.config.recording_dir.join("thumbnails"),
            std::time::Duration::from_secs(self.config.thumbnail_interval_secs),
        )?;
        self.thumbnails.lock().unwrap().insert(camera_id, handle);
        Ok(())
    }

    /// Stop the thumbnail-capture branch for a camera. No-op if none is running.
    async fn stop_thumbnail_capture(&self, camera_id: Uuid) {
        let handle = self.thumbnails.lock().unwrap().remove(&camera_id);
        if let Some(h) = handle {
            h.stop().await;
            tracing::info!(camera_id = %camera_id, "Thumbnail capture branch stopped");
        }
    }

    /// Return the restream URL for a camera/quality if that restream mount is active.
    pub fn restream_url(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        self.restream.restream_url(camera_id, quality)
    }

    /// Attach a ring-buffer appsink branch to a running camera pipeline.
    ///
    /// Returns `VmsError::Media` if the camera is not currently running or if
    /// GStreamer fails to link the new branch.
    pub fn attach_ring_buffer(
        &self,
        camera_id: Uuid,
        ring_buffer: Arc<Mutex<RingBuffer>>,
    ) -> Result<(), VmsError> {
        let pipeline = {
            let cameras = self.cameras.lock().unwrap();
            cameras
                .get(&camera_id)
                .ok_or_else(|| {
                    VmsError::Media(format!(
                        "camera {camera_id} is not running, cannot attach ring buffer"
                    ))
                })?
                .pipeline
                .clone()
        }; // lock dropped here so the GStreamer call runs without the mutex
        ring_buffer_branch::attach(&pipeline, camera_id, ring_buffer)?;
        self.ring_buffers.lock().unwrap().insert(camera_id);
        Ok(())
    }

    /// Detach the ring-buffer branch from a running camera pipeline.
    ///
    /// No-op if the camera is not running or has no ring-buffer branch.
    /// Cleanup is asynchronous; see [`ring_buffer_branch::detach`].
    ///
    /// Doesn't close the main pipeline itself: a ring buffer only runs for a
    /// pipeline that also holds the camera, and that hold's release does.
    pub fn detach_ring_buffer(&self, camera_id: Uuid) -> Result<(), VmsError> {
        self.ring_buffers.lock().unwrap().remove(&camera_id);
        let pipeline = {
            let cameras = self.cameras.lock().unwrap();
            match cameras.get(&camera_id) {
                Some(h) => h.pipeline.clone(),
                None => return Ok(()),
            }
        }; // lock dropped here
        ring_buffer_branch::detach(&pipeline, camera_id)
    }

    /// Return the codec currently in use for a camera/quality's restream, if running.
    pub fn restream_codec(&self, camera_id: Uuid, quality: StreamQuality) -> Option<String> {
        self.restream.codec(camera_id, quality)
    }

    /// The codec the camera's main stream negotiated, if its pipeline is
    /// running and connected.
    pub fn main_codec(&self, camera_id: Uuid) -> Option<String> {
        self.cameras
            .lock()
            .unwrap()
            .get(&camera_id)
            .and_then(|h| h.naming.codec())
    }

    /// Return `true` if a camera's live pipeline is running, whether or not
    /// it is recording (see [`is_recording`](Self::is_recording)).
    pub fn is_running(&self, camera_id: Uuid) -> bool {
        self.cameras.lock().unwrap().contains_key(&camera_id)
    }

    /// Return the list of currently running camera IDs.
    pub fn running_cameras(&self) -> Vec<Uuid> {
        self.cameras.lock().unwrap().keys().copied().collect()
    }

    /// Return a snapshot of RTSP URLs for all currently running cameras.
    pub fn rtsp_urls(&self) -> std::collections::HashMap<Uuid, String> {
        self.cameras
            .lock()
            .unwrap()
            .iter()
            .map(|(&id, h)| (id, h.rtsp_url.clone()))
            .collect()
    }

    /// Capture a single still frame from a running camera and write it to `output_dir`.
    ///
    /// Taps the camera's live tee, so no second RTSP connection is opened. A
    /// temporary `decodebin -> videoconvert -> jpegenc/pngenc -> appsink` branch
    /// captures one frame and is then detached. The wait depends on the
    /// camera's keyframe interval and times out after 5 s.
    ///
    /// Returns the path of the written file on success.
    pub async fn capture_snapshot(
        &self,
        camera_id: Uuid,
        format: &str,
        quality: u8,
        output_dir: &Path,
    ) -> Result<PathBuf, VmsError> {
        let pipeline = {
            let cameras = self.cameras.lock().unwrap();
            cameras
                .get(&camera_id)
                .ok_or_else(|| VmsError::Media(format!("camera {camera_id} is not running")))?
                .pipeline
                .clone()
        };

        std::fs::create_dir_all(output_dir)
            .map_err(|e| VmsError::Media(format!("create snapshot dir: {e}")))?;

        let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
        let ext = if format == "png" { "png" } else { "jpg" };
        let filename = format!("snap_{}_{}.{}", camera_id.as_simple(), ts, ext);
        let output_path = output_dir.join(&filename);

        let out = output_path.clone();
        let fmt = format.to_string();

        tokio::task::spawn_blocking(move || {
            snapshot_from_tee(&pipeline, camera_id, &fmt, quality, &out)
        })
        .await
        .map_err(|e| VmsError::Media(format!("snapshot task: {e}")))??;

        tracing::info!(
            camera_id = %camera_id,
            path = %output_path.display(),
            "Snapshot captured"
        );
        Ok(output_path)
    }
}

// -- Snapshot helper --

/// Attach a one-shot decode branch to the live camera tee, pull one frame, detach.
///
/// Branch: `tee -> queue -> decodebin -> videoconvert -> [jpegenc|pngenc] -> appsink`
///
/// `decodebin` handles codec detection automatically (H.264, H.265, MJPEG, AV1).
/// The `pad-added` callback links its decoded video src pad to `videoconvert`.
/// The appsink callback sends the encoded frame bytes over a sync channel, and
/// this thread waits up to 5 s, which covers one GOP on most cameras.
fn snapshot_from_tee(
    pipeline: &gstreamer::Pipeline,
    camera_id: Uuid,
    format: &str,
    quality: u8,
    output: &Path,
) -> Result<(), VmsError> {
    let id = camera_id.as_simple().to_string();
    let tee_el_name = format!("cam_{id}_tee");

    let tee = pipeline
        .by_name(&tee_el_name)
        .ok_or_else(|| VmsError::Media(format!("tee not found for camera {camera_id}")))?;

    // -- Build branch elements --
    let queue = gstreamer::ElementFactory::make("queue")
        .name(format!("cam_{id}_snapqueue"))
        .property("max-size-buffers", 8u32)
        .property("max-size-bytes", 0u32)
        .property("max-size-time", 0u64)
        .build()
        .map_err(|e| VmsError::Media(format!("snapshot queue: {e}")))?;

    let decodebin = gstreamer::ElementFactory::make("decodebin")
        .name(format!("cam_{id}_snapdecode"))
        .build()
        .map_err(|e| VmsError::Media(format!("snapshot decodebin: {e}")))?;

    let convert = gstreamer::ElementFactory::make("videoconvert")
        .name(format!("cam_{id}_snapconvert"))
        .build()
        .map_err(|e| VmsError::Media(format!("snapshot videoconvert: {e}")))?;

    let encoder_name = if format == "png" { "pngenc" } else { "jpegenc" };
    let encoder = {
        let mut b = gstreamer::ElementFactory::make(encoder_name).name(format!("cam_{id}_snapenc"));
        if format != "png" {
            b = b.property("quality", quality as i32);
        }
        b.build()
            .map_err(|e| VmsError::Media(format!("{encoder_name}: {e}")))?
    };

    let appsink = gstreamer_app::AppSink::builder()
        .name(format!("cam_{id}_snapsink"))
        .max_buffers(1u32)
        .drop(false)
        .sync(false)
        .build();

    // -- Add to pipeline --
    pipeline
        .add_many([
            &queue,
            &decodebin,
            &convert,
            &encoder,
            appsink.upcast_ref::<gstreamer::Element>(),
        ])
        .map_err(|e| VmsError::Media(format!("add snapshot branch: {e}")))?;

    // Link static chain: convert -> encoder -> appsink
    gstreamer::Element::link_many([
        &convert,
        &encoder,
        appsink.upcast_ref::<gstreamer::Element>(),
    ])
    .map_err(|e| VmsError::Media(format!("link snapshot chain: {e}")))?;

    // Link queue -> decodebin (encoded video in, decoded video out via pad-added)
    queue
        .link(&decodebin)
        .map_err(|e| VmsError::Media(format!("link queue->decodebin: {e}")))?;

    // Wire decodebin's dynamic video src pad to videoconvert
    let convert_weak = convert.downgrade();
    decodebin.connect_pad_added(move |_, src_pad| {
        let caps = match src_pad.current_caps() {
            Some(c) => c,
            None => return,
        };
        let s = match caps.structure(0) {
            Some(s) => s,
            None => return,
        };
        if !s.name().starts_with("video/") {
            return;
        }
        let Some(convert) = convert_weak.upgrade() else {
            return;
        };
        let Some(sink_pad) = convert.static_pad("sink") else {
            return;
        };
        if !sink_pad.is_linked() {
            src_pad.link(&sink_pad).ok();
        }
    });

    // Appsink callback: send the first encoded frame over a sync channel
    let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(1);
    let tx = Arc::new(Mutex::new(Some(tx)));
    appsink.set_callbacks(
        gstreamer_app::AppSinkCallbacks::builder()
            .new_sample(move |sink| {
                let sample = sink
                    .pull_sample()
                    .map_err(|_| gstreamer::FlowError::Error)?;
                let buffer = sample.buffer().ok_or(gstreamer::FlowError::Error)?;
                let map = buffer
                    .map_readable()
                    .map_err(|_| gstreamer::FlowError::Error)?;
                if let Some(sender) = tx.lock().ok().and_then(|mut g| g.take()) {
                    let _ = sender.send(map.to_vec());
                }
                Ok(gstreamer::FlowSuccess::Ok)
            })
            .build(),
    );

    // Sink first, tee last, so no buffer reaches an element still in `Null`.
    for el in [
        appsink.upcast_ref::<gstreamer::Element>(),
        &encoder,
        &convert,
        &decodebin,
        &queue,
    ] {
        crate::camera_stream::sync_branch_state(el)
            .map_err(|e| VmsError::Media(format!("sync snapshot element: {e}")))?;
    }

    let tee_src = tee
        .request_pad_simple("src_%u")
        .ok_or_else(|| VmsError::Media("tee: no src pad for snapshot".into()))?;
    let queue_sink = queue
        .static_pad("sink")
        .ok_or_else(|| VmsError::Media("snapshot queue has no sink pad".into()))?;
    tee_src
        .link(&queue_sink)
        .map_err(|e| VmsError::Media(format!("link tee->snapshot queue: {e}")))?;

    // Decoding can only start at a keyframe, so this waits up to one GOP.
    let frame_data = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .map_err(|_| {
            VmsError::Media(format!(
                "snapshot timeout for camera {camera_id}, no frame within 5 s"
            ))
        })?;

    std::fs::write(output, &frame_data)
        .map_err(|e| VmsError::Media(format!("write snapshot: {e}")))?;

    // Detach the branch asynchronously (same probe pattern as ring_buffer_branch::detach)
    detach_snapshot_branch(pipeline, camera_id, &tee, &tee_src, &queue_sink);

    Ok(())
}

/// Detach the snapshot branch from the tee using a blocking pad probe.
///
/// Follows the same pattern as `ring_buffer_branch::detach`: block the tee src pad,
/// unlink + remove elements inside the probe, then release the tee request pad from
/// a short-lived std thread once the probe has fired.
fn detach_snapshot_branch(
    pipeline: &gstreamer::Pipeline,
    camera_id: Uuid,
    tee: &gstreamer::Element,
    tee_src: &gstreamer::Pad,
    queue_sink: &gstreamer::Pad,
) {
    let id = camera_id.as_simple().to_string();
    let names = [
        format!("cam_{id}_snapqueue"),
        format!("cam_{id}_snapdecode"),
        format!("cam_{id}_snapconvert"),
        format!("cam_{id}_snapenc"),
        format!("cam_{id}_snapsink"),
    ];
    let elements: Vec<gstreamer::Element> =
        names.iter().filter_map(|n| pipeline.by_name(n)).collect();

    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let pipeline_clone = pipeline.clone();
    let tee_clone = tee.clone();
    let tee_src_clone = tee_src.clone();
    let queue_sink_clone = queue_sink.clone();

    tee_src.add_probe(gstreamer::PadProbeType::BLOCK_DOWNSTREAM, move |pad, _| {
        pad.unlink(&queue_sink_clone).ok();
        for el in &elements {
            el.set_state(gstreamer::State::Null).ok();
            pipeline_clone.remove(el).ok();
        }
        let _ = done_tx.send(());
        gstreamer::PadProbeReturn::Remove
    });

    std::thread::spawn(move || {
        match done_rx.recv_timeout(std::time::Duration::from_secs(5)) {
            Ok(()) => tracing::info!(camera_id = %camera_id, "Snapshot branch detached"),
            Err(_) => tracing::warn!(
                camera_id = %camera_id,
                "snapshot detach probe timed out, releasing tee pad anyway",
            ),
        }
        tee_clone.release_request_pad(&tee_src_clone);
    });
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

    /// Nothing listens here, so the main pipeline starts but never connects.
    const UNREACHABLE: &str = "rtsp://127.0.0.1:1/none";

    fn manager(dir: &ScratchDir) -> MediaManager {
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            ..Default::default()
        };
        MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap()
    }

    async fn start_main_restream(media: &MediaManager, camera_id: Uuid) {
        media
            .start_restream(
                camera_id,
                StreamQuality::Main,
                UNREACHABLE,
                None,
                Some("H264"),
            )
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

        media.hold_live(cam, UNREACHABLE, None).await.unwrap();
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

        // The camera never sends a codec, so the recording branch can't attach,
        // but the main pipeline is left open as it is for an unreachable camera.
        assert!(media.start_recording(cam, UNREACHABLE, None).await.is_err());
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

    /// Serves H264 over RTSP on a free local port. The first session stops
    /// sending video after a few frames but stays open; later sessions stream
    /// normally. Returns the stream URL.
    fn camera_that_goes_quiet_once() -> String {
        use gstreamer::prelude::*;
        use gstreamer_rtsp_server::prelude::*;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::sync::Arc;

        gstreamer::init().unwrap();
        let context = gstreamer::glib::MainContext::new();
        let server = gstreamer_rtsp_server::RTSPServer::new();
        server.set_address("127.0.0.1");
        server.set_service("0");
        let factory = gstreamer_rtsp_server::RTSPMediaFactory::new();
        factory.set_launch(
            "( videotestsrc is-live=true ! video/x-raw,width=160,height=120,framerate=10/1 \
             ! openh264enc complexity=low gop-size=10 \
             ! rtph264pay name=pay0 pt=96 )",
        );
        let sessions = Arc::new(AtomicU32::new(0));
        factory.connect_media_configure(move |_, media| {
            if sessions.fetch_add(1, Ordering::SeqCst) > 0 {
                return;
            }
            let bin = media.element().downcast::<gstreamer::Bin>().unwrap();
            let pay_src = bin.by_name("pay0").unwrap().static_pad("src").unwrap();
            let sent = AtomicU32::new(0);
            let data = gstreamer::PadProbeType::BUFFER | gstreamer::PadProbeType::BUFFER_LIST;
            pay_src.add_probe(data, move |_, _| {
                if sent.fetch_add(1, Ordering::SeqCst) < 20 {
                    gstreamer::PadProbeReturn::Ok
                } else {
                    gstreamer::PadProbeReturn::Handled
                }
            });
        });
        server.mount_points().unwrap().add_factory("/cam", factory);
        server.attach(Some(&context)).unwrap();
        let port = server.bound_port();
        std::thread::spawn(move || {
            let _server = server;
            gstreamer::glib::MainLoop::new(Some(&context), false).run();
        });
        format!("rtsp://127.0.0.1:{port}/cam")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn camera_that_stops_sending_is_restarted() {
        use gstreamer::prelude::*;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        let dir = ScratchDir::new("stall-restart");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, mut live_rx) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            stall_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let url = camera_that_goes_quiet_once();

        media.hold_live(cam, &url, None).await.unwrap();
        assert_eq!(live_rx.recv().await, Some(cam));
        let restarted = tokio::time::timeout(Duration::from_secs(20), live_rx.recv()).await;
        assert_eq!(
            restarted,
            Ok(Some(cam)),
            "the quiet camera was never restarted"
        );

        let pipeline = media.cameras.lock().unwrap()[&cam].pipeline.clone();
        let tee_sink = pipeline
            .by_name(&super::main_tee_name(cam))
            .unwrap()
            .static_pad("sink")
            .unwrap();
        let buffers = Arc::new(AtomicU64::new(0));
        let counted = buffers.clone();
        tee_sink.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            gstreamer::PadProbeReturn::Ok
        });
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(
            buffers.load(Ordering::SeqCst) > 0,
            "no data after the restart"
        );

        media.release_live(cam).await;
    }

    /// Forwards TCP connections to `target`. Every open connection is cut
    /// each time `cut` is called, and `drop_for` also refuses new ones for a
    /// while, like a camera that goes away.
    struct CuttableProxy {
        port: u16,
        open: std::sync::Arc<std::sync::Mutex<Vec<std::net::TcpStream>>>,
        down_until: std::sync::Arc<std::sync::Mutex<std::time::Instant>>,
    }

    impl CuttableProxy {
        fn new(target: u16) -> Self {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let open = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let accepted = open.clone();
            let down_until = std::sync::Arc::new(std::sync::Mutex::new(std::time::Instant::now()));
            let down = down_until.clone();
            std::thread::spawn(move || {
                for client in listener.incoming().flatten() {
                    if std::time::Instant::now() < *down.lock().unwrap() {
                        continue;
                    }
                    let server = std::net::TcpStream::connect(("127.0.0.1", target)).unwrap();
                    for (from, to) in [(&client, &server), (&server, &client)] {
                        let mut from = from.try_clone().unwrap();
                        let mut to = to.try_clone().unwrap();
                        std::thread::spawn(move || {
                            std::io::copy(&mut from, &mut to).ok();
                            to.shutdown(std::net::Shutdown::Both).ok();
                        });
                    }
                    accepted.lock().unwrap().extend([client, server]);
                }
            });
            Self {
                port,
                open,
                down_until,
            }
        }

        fn drop_for(&self, secs: u64) {
            *self.down_until.lock().unwrap() =
                std::time::Instant::now() + std::time::Duration::from_secs(secs);
            self.cut();
        }

        fn cut(&self) {
            for stream in self.open.lock().unwrap().drain(..) {
                stream.shutdown(std::net::Shutdown::Both).ok();
            }
        }
    }

    /// Serves H264 at 10 fps with a keyframe per second over RTSP, TCP only,
    /// and returns its port. The stream is at `/cam`.
    fn tcp_camera() -> u16 {
        use gstreamer_rtsp_server::prelude::*;

        gstreamer::init().unwrap();
        let context = gstreamer::glib::MainContext::new();
        let server = gstreamer_rtsp_server::RTSPServer::new();
        server.set_address("127.0.0.1");
        server.set_service("0");
        let factory = gstreamer_rtsp_server::RTSPMediaFactory::new();
        factory.set_protocols(gstreamer_rtsp_server::gst_rtsp::RTSPLowerTrans::TCP);
        factory.set_launch(
            "( videotestsrc is-live=true ! video/x-raw,width=160,height=120,framerate=10/1 \
             ! openh264enc complexity=low gop-size=10 \
             ! rtph264pay name=pay0 pt=96 )",
        );
        server.mount_points().unwrap().add_factory("/cam", factory);
        server.attach(Some(&context)).unwrap();
        let port = server.bound_port() as u16;
        std::thread::spawn(move || {
            let _server = server;
            gstreamer::glib::MainLoop::new(Some(&context), false).run();
        });
        port
    }

    /// Number of video frames a demuxer reads from `path`, which must be a
    /// complete, readable MP4.
    fn mp4_frames(path: &str) -> u64 {
        use gstreamer::prelude::*;
        use std::sync::atomic::{AtomicU64, Ordering};

        let pipeline = gstreamer::parse::launch(&format!(
            "filesrc location={path} ! qtdemux ! fakesink name=sink sync=false"
        ))
        .unwrap()
        .downcast::<gstreamer::Pipeline>()
        .unwrap();
        let frames = std::sync::Arc::new(AtomicU64::new(0));
        let counted = frames.clone();
        let sink = pipeline
            .by_name("sink")
            .unwrap()
            .static_pad("sink")
            .unwrap();
        sink.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            gstreamer::PadProbeReturn::Ok
        });
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        let end = pipeline.bus().unwrap().timed_pop_filtered(
            gstreamer::ClockTime::from_seconds(10),
            &[gstreamer::MessageType::Eos, gstreamer::MessageType::Error],
        );
        pipeline.set_state(gstreamer::State::Null).unwrap();
        assert!(
            end.is_some_and(|m| m.type_() == gstreamer::MessageType::Eos),
            "{path} is not readable"
        );
        frames.load(Ordering::SeqCst)
    }

    /// Number of video buffers an RTSP client receives from `url` in `secs`.
    fn rtsp_frames(url: &str, secs: u64) -> u64 {
        use gstreamer::prelude::*;
        use std::sync::atomic::{AtomicU64, Ordering};

        let pipeline = gstreamer::parse::launch(&format!(
            "rtspsrc location={url} protocols=tcp ! fakesink name=sink sync=false"
        ))
        .unwrap()
        .downcast::<gstreamer::Pipeline>()
        .unwrap();
        let frames = std::sync::Arc::new(AtomicU64::new(0));
        let counted = frames.clone();
        let sink = pipeline
            .by_name("sink")
            .unwrap()
            .static_pad("sink")
            .unwrap();
        sink.add_probe(gstreamer::PadProbeType::BUFFER, move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            gstreamer::PadProbeReturn::Ok
        });
        pipeline.set_state(gstreamer::State::Playing).unwrap();
        std::thread::sleep(std::time::Duration::from_secs(secs));
        pipeline.set_state(gstreamer::State::Null).unwrap();
        frames.load(Ordering::SeqCst)
    }

    /// A camera that records, runs motion detection and restreams main and
    /// sub records and restreams again after it was gone for 10 s.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_branch_resumes_after_the_camera_was_gone() {
        use std::time::Duration;
        use vms_core::RecordingChunkEvent;

        let dir = ScratchDir::new("all-branches-reconnect");
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let config = MediaConfig {
            recording_dir: dir.0.clone(),
            rtsp_bind: "127.0.0.1:0".into(),
            chunk_duration_secs: 4,
            stall_timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
        let cam = Uuid::new_v4();
        let proxy = CuttableProxy::new(tcp_camera());
        let url = format!("rtsp://127.0.0.1:{}/cam", proxy.port);

        for quality in [StreamQuality::Main, StreamQuality::Sub] {
            media
                .start_restream(cam, quality, &url, Some(&url), Some("H264"))
                .await
                .unwrap();
        }
        media.set_motion_detection_enabled(cam, true).await;
        media.start_recording(cam, &url, Some(&url)).await.unwrap();
        tokio::time::sleep(Duration::from_secs(6)).await;

        proxy.drop_for(10);
        tokio::time::sleep(Duration::from_secs(10)).await;
        while chunk_rx.try_recv().is_ok() {}

        let opened = tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                if let Some(RecordingChunkEvent::Opened { .. }) = chunk_rx.recv().await {
                    break;
                }
            }
        })
        .await;
        assert!(
            opened.is_ok(),
            "recording never resumed after the camera came back"
        );
        for quality in [StreamQuality::Main, StreamQuality::Sub] {
            let restream = media.restream_url(cam, quality).unwrap();
            let url = restream.clone();
            let frames = tokio::task::spawn_blocking(move || rtsp_frames(&url, 3))
                .await
                .unwrap();
            assert!(
                frames > 0,
                "no video from {restream} after the camera came back"
            );
        }
        media.shutdown().await.unwrap();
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
    async fn recording_resumes_after_the_camera_reconnects() {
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
        let mut sessions = Vec::new();
        for _ in 0..2 {
            proxy.cut();
            let restarted = tokio::time::timeout(Duration::from_secs(30), live_rx.recv()).await;
            assert_eq!(restarted, Ok(Some(cam)), "the camera never reconnected");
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
            "the pipeline restarted without a disconnect"
        );

        for (i, events) in sessions.iter().enumerate() {
            let (mut opened, mut ended, mut closed) = (HashSet::new(), HashSet::new(), Vec::new());
            for event in events {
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
            assert_eq!(opened, ended, "session {i} left a chunk open");
            assert!(closed.len() >= 3, "session {i} closed only {closed:?}");
            let frames: u64 = closed.iter().map(|path| mp4_frames(path)).sum();
            assert!(
                frames >= (session_secs - 3) * 10,
                "session {i} recorded {frames} frames"
            );
        }
    }
}
