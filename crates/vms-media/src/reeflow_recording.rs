//! Recording reeflow camera streams into Chunks, with the backend's chunk
//! names (`cam_<id>/cam_<id>_<session>_chunk<n>.mp4`) and chunk events.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use reeflow::{
    Recorder, RecorderConfig, RecorderEvent, RecorderHosts, Recording, Recovery, Stream,
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;
use vms_core::RecordingChunkEvent;

/// How long stopping a recording waits for its last Chunk to close.
const CLOSE_WAIT: Duration = Duration::from_secs(10);

/// A Chunk that follows the last one without a gap starts where it ended,
/// unless the wall clock is further ahead than this. A camera's frames can't
/// arrive that late without the stream stalling and the recorder noting a gap,
/// so it means the camera's clock drifted.
const REANCHOR_US: i64 = 10_000_000;

/// A Chunk start moved further than this from the recorder's is logged. The
/// recorder keeps rotated Chunks on one timeline, so it should not happen.
const MOVED_US: i64 = 1_000;

/// The camera streams' codecs, from their holds, by camera.
pub(crate) type Codecs = Arc<Mutex<HashMap<Uuid, String>>>;

/// The recorder for the recording dir, and what its events need.
pub(crate) struct Disk {
    recorder: Recorder,
    state: Arc<State>,
}

#[derive(Default)]
struct State {
    dir: PathBuf,
    naming: Mutex<HashMap<Uuid, Naming>>,
    /// Cameras with a Chunk open.
    open_chunks: Mutex<HashSet<Uuid>>,
    /// The codec of each camera's main stream, for its Chunks.
    codecs: Codecs,
    /// Waiting for a camera's open Chunk to close.
    close_waiters: Mutex<HashMap<Uuid, Vec<oneshot::Sender<()>>>>,
    /// Chunk starts moved off the recorder's by more than [`MOVED_US`].
    moved_starts: std::sync::atomic::AtomicUsize,
}

/// One recording session's names and timeline.
struct Naming {
    session: String,
    next: u32,
    indexes: HashMap<PathBuf, i32>,
    /// Start times given to the open Chunks, Unix microseconds.
    starts: HashMap<PathBuf, i64>,
    /// The end of the last closed Chunk.
    last: Option<Last>,
}

/// The end of a session's last closed Chunk.
#[derive(Clone, Copy, Debug)]
struct Last {
    end_us: i64,
    /// The recorder noted missing footage after it.
    gap: bool,
}

impl Naming {
    fn new() -> Self {
        Self {
            session: Utc::now().format("%Y%m%dT%H%M%S").to_string(),
            next: 0,
            indexes: HashMap::new(),
            starts: HashMap::new(),
            last: None,
        }
    }
}

/// The start time of a Chunk the recorder stamped `wall_us`.
///
/// A Chunk that continues the last one starts where that one ended, and after
/// a gap it starts at the wall clock, never before the last one ended. The
/// recorder already keeps rotated Chunks on one timeline, so this only guards
/// against overlaps, and moving a start is logged.
fn chunk_start(last: Option<Last>, wall_us: i64) -> i64 {
    match last {
        None => wall_us,
        Some(l) if l.gap => wall_us.max(l.end_us),
        Some(l) if wall_us > l.end_us.saturating_add(REANCHOR_US) => wall_us,
        Some(l) => l.end_us,
    }
}

/// The media duration of the Chunk at `path`, from its first frame to the
/// end of its last, in microseconds.
fn media_duration_us(path: &Path) -> Option<i64> {
    let info = reeflow::mp4_inspect(path).ok()?;
    i64::try_from(info.duration.as_micros())
        .ok()
        .filter(|d| *d > 0)
}

impl Disk {
    /// How many Chunk starts were moved off the recorder's.
    #[cfg(test)]
    pub(crate) fn moved_starts(&self) -> usize {
        self.state
            .moved_starts
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Starts the recorder for `dir` and recovers Chunks a crash left open,
    /// before anything records into it.
    pub(crate) fn start(
        engine: &reeflow::Engine,
        dir: &Path,
        chunk_duration: Duration,
        codecs: Codecs,
        chunk_tx: mpsc::UnboundedSender<RecordingChunkEvent>,
    ) -> Result<Self, reeflow::Error> {
        let state = Arc::new(State {
            dir: dir.to_path_buf(),
            codecs,
            ..Default::default()
        });
        let config = RecorderConfig {
            dir: dir.to_path_buf(),
            chunk_seconds: u32::try_from(chunk_duration.as_secs().max(1)).unwrap_or(u32::MAX),
            queue_bytes: 0,
        };
        let named = state.clone();
        let events = state.clone();
        let hosts = RecorderHosts {
            path_for: Some(Box::new(move |camera, _start_us| {
                Some(named.path_for(camera))
            })),
            on_event: Some(Box::new(move |e| events.on_event(e, &chunk_tx))),
            ..RecorderHosts::default()
        };
        let recorder = Recorder::new(engine, config, hosts)?;
        recover_all(dir);
        Ok(Self { recorder, state })
    }

    /// Records `stream` as `camera_id`, in a new session.
    pub(crate) fn record(
        &self,
        camera_id: Uuid,
        stream: &Stream,
    ) -> Result<Recording, reeflow::Error> {
        self.state
            .naming
            .lock()
            .unwrap()
            .insert(camera_id, Naming::new());
        self.recorder.record(stream, &camera_id.to_string())
    }

    /// Stops `recording` and waits for its open Chunk, if any, to close.
    pub(crate) async fn stop(&self, camera_id: Uuid, recording: Recording) {
        let closed = if self.state.open_chunks.lock().unwrap().contains(&camera_id) {
            let (tx, rx) = oneshot::channel();
            self.state
                .close_waiters
                .lock()
                .unwrap()
                .entry(camera_id)
                .or_default()
                .push(tx);
            Some(rx)
        } else {
            None
        };
        drop(recording);
        if let Some(rx) = closed {
            if tokio::time::timeout(CLOSE_WAIT, rx).await.is_err() {
                tracing::warn!(camera_id = %camera_id, "The last chunk did not close in time");
            }
        }
    }
}

impl State {
    fn path_for(&self, camera: &str) -> PathBuf {
        let Ok(camera_id) = camera.parse::<Uuid>() else {
            return self.dir.join(format!("{camera}.mp4"));
        };
        let mut naming = self.naming.lock().unwrap();
        let n = naming.entry(camera_id).or_insert_with(Naming::new);
        let index = n.next;
        n.next += 1;
        let path = self
            .dir
            .join(format!("cam_{}", camera_id.as_simple()))
            .join(format!(
                "cam_{}_{}_chunk{:05}.mp4",
                camera_id.as_simple(),
                n.session,
                index
            ));
        n.indexes.insert(path.clone(), index as i32);
        path
    }

    fn on_event(&self, event: &RecorderEvent, tx: &mpsc::UnboundedSender<RecordingChunkEvent>) {
        match event {
            RecorderEvent::ChunkOpened {
                camera,
                path,
                started_us,
            } => {
                let Ok(camera_id) = camera.parse::<Uuid>() else {
                    return;
                };
                let (chunk_index, start_us) = {
                    let mut naming = self.naming.lock().unwrap();
                    match naming.get_mut(&camera_id) {
                        Some(n) => {
                            let start_us = chunk_start(n.last, *started_us);
                            if (start_us - *started_us).abs() > MOVED_US {
                                self.moved_starts
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                tracing::warn!(
                                    camera_id = %camera_id,
                                    moved_ms = (start_us - *started_us) / 1_000,
                                    "Moved a recording Chunk's start to keep it from overlapping the last one"
                                );
                            }
                            n.starts.insert(path.clone(), start_us);
                            (n.indexes.get(path).copied().unwrap_or(0), start_us)
                        }
                        None => (0, *started_us),
                    }
                };
                let codec = self.codecs.lock().unwrap().get(&camera_id).cloned();
                self.open_chunks.lock().unwrap().insert(camera_id);
                let _ = tx.send(RecordingChunkEvent::Opened {
                    camera_id,
                    file_path: path.to_string_lossy().into_owned(),
                    chunk_index,
                    start_time: unix_us(start_us),
                    codec,
                });
            }
            RecorderEvent::ChunkClosed {
                camera,
                path,
                started_us,
                frames,
                duration_us,
                bytes,
            } => {
                let Ok(camera_id) = camera.parse::<Uuid>() else {
                    return;
                };
                let duration_us = media_duration_us(path).unwrap_or(*duration_us);
                let mut start_us = *started_us;
                if let Some(n) = self.naming.lock().unwrap().get_mut(&camera_id) {
                    n.indexes.remove(path);
                    if let Some(s) = n.starts.remove(path) {
                        start_us = s;
                    }
                    if *frames > 0 {
                        n.last = Some(Last {
                            end_us: start_us.saturating_add(duration_us),
                            gap: false,
                        });
                    }
                }
                let closed = Closed {
                    path,
                    started_us: start_us,
                    frames: *frames,
                    duration_us,
                    bytes: *bytes,
                };
                let _ = tx.send(closed_event(camera_id, &closed));
                self.open_chunks.lock().unwrap().remove(&camera_id);
                for waiter in self
                    .close_waiters
                    .lock()
                    .unwrap()
                    .remove(&camera_id)
                    .unwrap_or_default()
                {
                    let _ = waiter.send(());
                }
            }
            RecorderEvent::Gap { camera, cause } => {
                tracing::warn!(camera_id = %camera, ?cause, "Gap in the recording");
                if let Ok(camera_id) = camera.parse::<Uuid>() {
                    let mut naming = self.naming.lock().unwrap();
                    if let Some(last) = naming.get_mut(&camera_id).and_then(|n| n.last.as_mut()) {
                        last.gap = true;
                    }
                }
            }
            RecorderEvent::QueueHigh { camera } => {
                tracing::warn!(camera_id = %camera, "Recording disk falling behind");
            }
            RecorderEvent::Error { camera, message } => {
                tracing::error!(camera_id = %camera, error = %message, "Recording error");
            }
            RecorderEvent::DiskFailing { message } => {
                tracing::error!(error = %message, "Recording disk failing");
            }
            _ => {}
        }
    }
}

/// What the recorder says about a closed Chunk.
struct Closed<'a> {
    path: &'a Path,
    started_us: i64,
    frames: u64,
    duration_us: i64,
    bytes: u64,
}

/// Unix microseconds as a UTC time.
fn unix_us(us: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_micros(us).unwrap_or_default()
}

/// The chunk event for a closed Chunk. A Chunk without frames is discarded.
fn closed_event(camera_id: Uuid, info: &Closed) -> RecordingChunkEvent {
    let file_path = info.path.to_string_lossy().into_owned();
    if info.frames == 0 {
        return RecordingChunkEvent::Discarded {
            camera_id,
            file_path,
        };
    }
    RecordingChunkEvent::Closed {
        camera_id,
        file_path,
        end_time: unix_us(info.started_us.saturating_add(info.duration_us)),
        size_bytes: i64::try_from(info.bytes).unwrap_or(i64::MAX),
    }
}

/// Recovers every Chunk under the camera folders of `dir` that still has a
/// Journal, which only a crash leaves behind.
fn recover_all(dir: &Path) {
    let Ok(cameras) = std::fs::read_dir(dir) else {
        return;
    };
    for camera in cameras.filter_map(Result::ok) {
        if !camera.file_name().to_string_lossy().starts_with("cam_") {
            continue;
        }
        let Ok(files) = std::fs::read_dir(camera.path()) else {
            continue;
        };
        for journal in files.filter_map(Result::ok).map(|f| f.path()) {
            if !journal.to_string_lossy().ends_with(".mp4.jnl") {
                continue;
            }
            let chunk = journal.with_extension("");
            match reeflow::recover_chunk(&chunk) {
                Ok(Recovery::Recovered {
                    frames, dropped, ..
                }) => {
                    tracing::info!(chunk = %chunk.display(), frames, frames_dropped = dropped, "Recovered a chunk left open by a crash");
                }
                Ok(Recovery::Invalid { why }) => {
                    tracing::error!(chunk = %chunk.display(), why = %why, "Chunk can't be recovered, kept as is");
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::error!(chunk = %chunk.display(), error = %e, "Chunk recovery failed");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_are_named_like_the_gstreamer_ones_and_numbered_per_session() {
        let state = State {
            dir: PathBuf::from("/rec"),
            ..Default::default()
        };
        let cam = Uuid::new_v4();
        let first = state.path_for(&cam.to_string());
        let second = state.path_for(&cam.to_string());
        let simple = cam.as_simple().to_string();
        assert!(first.starts_with(format!("/rec/cam_{simple}")));
        let name = first.file_name().unwrap().to_string_lossy().into_owned();
        assert!(name.starts_with(&format!("cam_{simple}_")), "{name}");
        assert!(name.ends_with("_chunk00000.mp4"), "{name}");
        assert!(second.to_string_lossy().ends_with("_chunk00001.mp4"));
    }

    #[test]
    fn a_chunk_without_frames_is_discarded_and_others_close_at_their_end() {
        let cam = Uuid::new_v4();
        let path = PathBuf::from("/rec/a.mp4");
        let info = |frames| Closed {
            path: &path,
            started_us: 1_000_000_000,
            frames,
            duration_us: 4_000_000,
            bytes: 123,
        };
        assert!(matches!(
            closed_event(cam, &info(0)),
            RecordingChunkEvent::Discarded { .. }
        ));
        match closed_event(cam, &info(40)) {
            RecordingChunkEvent::Closed {
                end_time,
                size_bytes,
                ..
            } => {
                assert_eq!(end_time.timestamp(), 1_004);
                assert_eq!(size_bytes, 123);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_chunk_continues_the_last_one_and_starts_at_the_wall_clock_only_after_a_gap() {
        let ended = |gap| {
            Some(Last {
                end_us: 1_000_000_000,
                gap,
            })
        };
        assert_eq!(chunk_start(None, 5), 5);
        // A first frame that arrived 4 s late, or early, still continues the last Chunk.
        assert_eq!(chunk_start(ended(false), 1_004_000_000), 1_000_000_000);
        assert_eq!(chunk_start(ended(false), 996_000_000), 1_000_000_000);
        // Further behind than a stall allows: the camera's clock drifted.
        assert_eq!(chunk_start(ended(false), 1_011_000_000), 1_011_000_000);
        // After missing footage the wall clock shows the gap, but never an overlap.
        assert_eq!(chunk_start(ended(true), 1_003_000_000), 1_003_000_000);
        assert_eq!(chunk_start(ended(true), 999_000_000), 1_000_000_000);
    }
}
