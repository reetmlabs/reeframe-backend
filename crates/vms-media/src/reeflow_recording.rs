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
}

/// One recording session's names.
struct Naming {
    session: String,
    next: u32,
    indexes: HashMap<PathBuf, i32>,
}

impl Naming {
    fn new() -> Self {
        Self {
            session: Utc::now().format("%Y%m%dT%H%M%S").to_string(),
            next: 0,
            indexes: HashMap::new(),
        }
    }
}

impl Disk {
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
                let chunk_index = self
                    .naming
                    .lock()
                    .unwrap()
                    .get(&camera_id)
                    .and_then(|n| n.indexes.get(path).copied())
                    .unwrap_or(0);
                let codec = self.codecs.lock().unwrap().get(&camera_id).cloned();
                self.open_chunks.lock().unwrap().insert(camera_id);
                let _ = tx.send(RecordingChunkEvent::Opened {
                    camera_id,
                    file_path: path.to_string_lossy().into_owned(),
                    chunk_index,
                    start_time: unix_us(*started_us),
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
                if let Some(n) = self.naming.lock().unwrap().get_mut(&camera_id) {
                    n.indexes.remove(path);
                }
                let closed = Closed {
                    path,
                    started_us: *started_us,
                    frames: *frames,
                    duration_us: *duration_us,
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
}
