use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dashmap::DashMap;
use uuid::Uuid;
use vms_core::{RingBufferMode, VmsError};

/// A single encoded video frame with its presentation timestamp.
#[derive(Clone)]
pub struct TimestampedFrame {
    /// Presentation timestamp from the camera stream.
    pub pts: Duration,
    /// The encoded access unit in Annex B form, with the parameter sets
    /// before a keyframe.
    pub data: Arc<[u8]>,
    /// True when this frame carries no delta dependency (IDR / key frame).
    pub is_keyframe: bool,
}

/// Sliding-window buffer of `TimestampedFrame`s bounded by PTS span.
///
/// Frames are appended in PTS order. On each `push` the oldest frames are
/// evicted so the total span of buffered PTS values never exceeds
/// `max_duration`. At least one frame is always retained regardless of the
/// duration gap.
///
/// Always accessed behind an `Arc<Mutex<RingBuffer>>`, so it has no internal
/// locking.
pub struct RingBuffer {
    frames: VecDeque<TimestampedFrame>,
    max_duration: Duration,
}

impl RingBuffer {
    pub fn new(max_duration: Duration) -> Self {
        Self {
            frames: VecDeque::new(),
            max_duration,
        }
    }

    /// Append `frame` and evict frames that fall outside the rolling window.
    pub fn push(&mut self, frame: TimestampedFrame) {
        self.frames.push_back(frame);

        // Evict from the front while the span exceeds max_duration.
        // The `> 1` guard ensures we never drop the frame we just pushed.
        while self.frames.len() > 1 {
            let latest = self.frames.back().unwrap().pts;
            let front = self.frames.front().unwrap().pts;
            if latest.checked_sub(front).unwrap_or(Duration::ZERO) > self.max_duration {
                self.frames.pop_front();
            } else {
                break;
            }
        }
    }

    /// Return all frames whose PTS falls in `[event_pts - pre_secs, event_pts + post_secs]`.
    ///
    /// Returns an empty `Vec` if the buffer is empty or no frames fall in the window.
    pub fn extract(
        &self,
        pre_secs: u32,
        post_secs: u32,
        event_pts: Duration,
    ) -> Vec<TimestampedFrame> {
        let start = event_pts.saturating_sub(Duration::from_secs(u64::from(pre_secs)));
        let end = event_pts + Duration::from_secs(u64::from(post_secs));

        self.frames
            .iter()
            .filter(|f| f.pts >= start && f.pts <= end)
            .cloned()
            .collect()
    }

    /// PTS of the most recently buffered frame, or `None` if the buffer is empty.
    pub fn latest_pts(&self) -> Option<Duration> {
        self.frames.back().map(|f| f.pts)
    }

    /// Grow `max_duration` to `min_duration` if that is larger. Never shrinks,
    /// so a smaller request does not discard buffered history.
    pub fn grow_to(&mut self, min_duration: Duration) {
        if min_duration > self.max_duration {
            self.max_duration = min_duration;
        }
    }

    /// Number of frames currently in the buffer.
    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }
}

// -- RingBufferManager --

/// Manages one [`RingBuffer`] per camera, backed by GStreamer appsink branches.
///
/// Each `start` call creates a buffer and attaches an appsink branch to the
/// camera's live tee via [`MediaManager`]. Each `stop` call detaches the branch
/// and drops the buffer.
pub struct RingBufferManager {
    buffers: DashMap<Uuid, Arc<Mutex<RingBuffer>>>,
    media: Arc<crate::MediaManager>,
}

impl RingBufferManager {
    pub fn new(media: Arc<crate::MediaManager>) -> Arc<Self> {
        Arc::new(Self {
            buffers: DashMap::new(),
            media,
        })
    }

    /// Start buffering frames for `camera_id`.
    ///
    /// Creates a [`RingBuffer`] sized to hold `duration_secs` of footage and
    /// attaches an appsink branch to the camera's live GStreamer tee. If the
    /// camera is already being buffered, its capacity is grown to
    /// `duration_secs` instead. It is never shrunk, so one caller's smaller
    /// `duration_secs` cannot discard history another caller needs.
    pub fn start(
        &self,
        camera_id: Uuid,
        duration_secs: u32,
        mode: RingBufferMode,
    ) -> Result<(), VmsError> {
        if mode == RingBufferMode::Disk {
            return Err(VmsError::Config(
                "RingBufferMode::Disk is not yet implemented".into(),
            ));
        }

        if let Some(existing) = self.buffers.get(&camera_id) {
            existing
                .lock()
                .expect("ring buffer mutex poisoned")
                .grow_to(Duration::from_secs(u64::from(duration_secs)));
            return Ok(());
        }

        let ring_buffer = Arc::new(Mutex::new(RingBuffer::new(Duration::from_secs(u64::from(
            duration_secs,
        )))));

        self.media
            .attach_ring_buffer(camera_id, ring_buffer.clone())?;
        self.buffers.insert(camera_id, ring_buffer);

        tracing::info!(camera_id = %camera_id, duration_secs, "Ring buffer started");
        Ok(())
    }

    /// Stop buffering frames for `camera_id` and drop the stored frames.
    ///
    /// Detaches the appsink branch from the GStreamer tee. No-op if no buffer
    /// exists for this camera.
    pub fn stop(&self, camera_id: Uuid) -> Result<(), VmsError> {
        if self.buffers.remove(&camera_id).is_none() {
            return Ok(());
        }
        self.media.detach_ring_buffer(camera_id)?;
        tracing::info!(camera_id = %camera_id, "Ring buffer stopped");
        Ok(())
    }

    /// Return a handle to the ring buffer for `camera_id`, or `None` if not running.
    ///
    /// The caller can lock the buffer to call [`RingBuffer::extract`] for clip
    /// extraction without going through the manager.
    pub fn get(&self, camera_id: Uuid) -> Option<Arc<Mutex<RingBuffer>>> {
        self.buffers.get(&camera_id).map(|e| e.clone())
    }

    /// PTS of the most recently buffered frame for `camera_id`.
    ///
    /// Returns `None` if no buffer is running for this camera or the buffer is empty.
    /// Used by the `extract_clip` action handler to anchor the extraction window
    /// to the moment the pipeline fired.
    pub fn latest_pts(&self, camera_id: Uuid) -> Option<Duration> {
        self.buffers
            .get(&camera_id)
            .and_then(|rb| rb.lock().ok().and_then(|rb| rb.latest_pts()))
    }

    /// Extract frames around `event_pts` from the ring buffer and mux them into
    /// an MP4 file in `output_dir`.
    ///
    /// The pre-event window is widened by `EXTRACT_CLIP_KEYFRAME_SEARCH_SECS`
    /// (5 s) to catch a keyframe, and the result is trimmed to start on the
    /// first keyframe in that widened window. The clip ends at
    /// `event_pts + post_secs`.
    ///
    /// The muxer runs in `spawn_blocking`, so this is safe to `.await` from
    /// async code.
    pub async fn extract_clip(
        &self,
        camera_id: Uuid,
        pre_secs: u32,
        post_secs: u32,
        event_pts: Duration,
        output_dir: &Path,
    ) -> Result<PathBuf, VmsError> {
        let ring = self
            .get(camera_id)
            .ok_or_else(|| VmsError::Media(format!("no ring buffer for camera {camera_id}")))?;

        // Grab a wider window so we capture an IDR frame before the clip start.
        let frames = {
            let rb = ring.lock().expect("ring buffer mutex poisoned");
            rb.extract(
                pre_secs + vms_core::action::EXTRACT_CLIP_KEYFRAME_SEARCH_SECS,
                post_secs,
                event_pts,
            )
        };

        if frames.is_empty() {
            return Err(VmsError::Media(format!(
                "ring buffer empty for camera {camera_id} at event PTS {event_pts:?}"
            )));
        }

        let frames = align_to_keyframe(frames);

        if frames.is_empty() {
            return Err(VmsError::Media(format!(
                "no keyframe found in ring buffer for camera {camera_id}"
            )));
        }

        std::fs::create_dir_all(output_dir)
            .map_err(|e| VmsError::Media(format!("create clip dir: {e}")))?;

        let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
        let filename = format!("clip_{}_{}.mp4", camera_id.as_simple(), ts);
        let output_path = output_dir.join(&filename);

        // The ring buffer taps the main pipeline's tee (see
        // `MediaManager::attach_ring_buffer`), so its frames use the main
        // stream's codec.
        let codec = self.media.main_codec(camera_id).ok_or_else(|| {
            VmsError::Media(format!("main stream codec unknown for camera {camera_id}"))
        })?;

        let out = output_path.clone();
        tokio::task::spawn_blocking(move || mux_to_mp4(frames, &out, &codec))
            .await
            .map_err(|e| VmsError::Media(format!("spawn_blocking clip mux: {e}")))??;

        tracing::info!(
            camera_id = %camera_id,
            path = %output_path.display(),
            "Clip extracted"
        );
        Ok(output_path)
    }
}

// -- Clip extraction helpers --

/// Trim `frames` to start at the first IDR/keyframe.
fn align_to_keyframe(mut frames: Vec<TimestampedFrame>) -> Vec<TimestampedFrame> {
    match frames.iter().position(|f| f.is_keyframe) {
        Some(idx) => {
            frames.drain(..idx);
            frames
        }
        // Without a keyframe nothing can be muxed into a valid clip, so
        // return empty and let the caller's empty check report it.
        None => Vec::new(),
    }
}

/// Write Annex B access units into an MP4 file at `output` with reeflow's
/// clip writer. The clip starts at the first keyframe carrying the parameter
/// sets; times start from zero. Blocking.
///
/// Supported `codec` values (case-insensitive): `"H264"`, `"H265"`, `"HEVC"`.
fn mux_to_mp4(frames: Vec<TimestampedFrame>, output: &Path, codec: &str) -> Result<(), VmsError> {
    let codec = match codec.to_uppercase().as_str() {
        "H264" => reeflow::Codec::H264,
        "H265" | "HEVC" => reeflow::Codec::H265,
        other => {
            return Err(VmsError::Media(format!(
                "mux_to_mp4: unsupported codec '{other}'"
            )))
        }
    };
    let fail = |why: String| VmsError::Media(format!("clip {}: {why}", output.display()));
    if frames.is_empty() {
        return Err(fail("no frames".into()));
    }
    let clip: Vec<reeflow::ClipFrame> = frames
        .iter()
        .map(|f| reeflow::ClipFrame {
            data: &f.data,
            pts_us: i64::try_from(f.pts.as_micros()).unwrap_or(i64::MAX),
            keyframe: f.is_keyframe,
        })
        .collect();
    match std::fs::remove_file(output) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(fail(e.to_string())),
        _ => {}
    }
    reeflow::mp4_write_clip(output, codec, &clip)
        .map(|_| ())
        .map_err(|e| match e.error.kind {
            reeflow::ErrorKind::NotFound => fail("no keyframe carries the parameter sets".into()),
            _ => fail(e.to_string()),
        })
}

// -- Tests --

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(pts_secs: u64) -> TimestampedFrame {
        TimestampedFrame {
            pts: Duration::from_secs(pts_secs),
            data: Arc::from(vec![pts_secs as u8].as_slice()),
            is_keyframe: false,
        }
    }

    fn keyframe(pts_secs: u64) -> TimestampedFrame {
        TimestampedFrame {
            is_keyframe: true,
            ..frame(pts_secs)
        }
    }

    // Pushing frames that span less than max_duration keeps all of them.
    #[test]
    fn no_eviction_within_window() {
        let mut rb = RingBuffer::new(Duration::from_secs(10));
        for s in 0..=5 {
            rb.push(frame(s));
        }
        assert_eq!(rb.len(), 6);
    }

    // Once the span exceeds max_duration, old frames are evicted from the front.
    #[test]
    fn evicts_old_frames_beyond_max_duration() {
        let mut rb = RingBuffer::new(Duration::from_secs(5));
        for s in 0..=10 {
            rb.push(frame(s));
        }
        // latest = 10s, max_duration = 5s -> frames at 0..4 should be evicted
        // frame at T=5 should survive (10 - 5 == 5, not > 5)
        let pts_values: Vec<u64> = rb.frames.iter().map(|f| f.pts.as_secs()).collect();
        assert!(
            pts_values.first() == Some(&5),
            "oldest kept frame should be T=5, got {pts_values:?}"
        );
        assert_eq!(*pts_values.last().unwrap(), 10);
    }

    // Growing the capacity lets subsequently pushed frames extend further
    // back before eviction kicks in.
    #[test]
    fn grow_to_extends_eviction_window() {
        let mut rb = RingBuffer::new(Duration::from_secs(5));
        for s in 0..=10 {
            rb.push(frame(s));
        }
        rb.grow_to(Duration::from_secs(20));
        for s in 11..=15 {
            rb.push(frame(s));
        }
        // Nothing older than T=15-20=-5 should have been evicted since the
        // grow, so everything from the first loop that survived it (T=5..)
        // is still present alongside the new frames.
        let pts_values: Vec<u64> = rb.frames.iter().map(|f| f.pts.as_secs()).collect();
        assert_eq!(pts_values.first(), Some(&5));
        assert_eq!(pts_values.last(), Some(&15));
    }

    // A smaller request than the current capacity is ignored, not shrunk.
    #[test]
    fn grow_to_never_shrinks() {
        let mut rb = RingBuffer::new(Duration::from_secs(20));
        for s in 0..=10 {
            rb.push(frame(s));
        }
        rb.grow_to(Duration::from_secs(5));
        // Still governed by the original 20s capacity, so nothing evicted.
        assert_eq!(rb.len(), 11);
    }

    // A single frame is never evicted even if the gap would exceed max_duration.
    #[test]
    fn single_frame_never_evicted() {
        let mut rb = RingBuffer::new(Duration::from_secs(0));
        rb.push(frame(100));
        assert_eq!(rb.len(), 1);
    }

    // extract returns only frames inside [event_pts - pre, event_pts + post].
    #[test]
    fn extract_returns_correct_window() {
        let mut rb = RingBuffer::new(Duration::from_secs(30));
        for s in 0..=20 {
            rb.push(frame(s));
        }
        // event at T=10, window [8, 12]
        let clip = rb.extract(2, 2, Duration::from_secs(10));
        let pts: Vec<u64> = clip.iter().map(|f| f.pts.as_secs()).collect();
        assert_eq!(pts, vec![8, 9, 10, 11, 12]);
    }

    // extract on an empty buffer returns an empty Vec without panicking.
    #[test]
    fn extract_empty_buffer_returns_empty() {
        let rb = RingBuffer::new(Duration::from_secs(10));
        let clip = rb.extract(5, 5, Duration::from_secs(10));
        assert!(clip.is_empty());
    }

    // extract window that starts before T=0 is clamped correctly by saturating_sub.
    #[test]
    fn extract_window_clamped_at_zero() {
        let mut rb = RingBuffer::new(Duration::from_secs(30));
        for s in 0..=5 {
            rb.push(frame(s));
        }
        // event at T=2, pre=10 -> start = saturating_sub -> 0
        let clip = rb.extract(10, 0, Duration::from_secs(2));
        let pts: Vec<u64> = clip.iter().map(|f| f.pts.as_secs()).collect();
        assert_eq!(pts, vec![0, 1, 2]);
    }

    // align_to_keyframe trims everything before the first IDR frame.
    #[test]
    fn align_to_keyframe_trims_leading_delta_frames() {
        let frames = vec![frame(0), frame(1), keyframe(2), frame(3), frame(4)];
        let aligned = align_to_keyframe(frames);
        let pts: Vec<u64> = aligned.iter().map(|f| f.pts.as_secs()).collect();
        assert_eq!(pts, vec![2, 3, 4]);
    }

    // align_to_keyframe returns all frames unchanged when the first is already a keyframe.
    #[test]
    fn align_to_keyframe_noop_when_already_aligned() {
        let frames = vec![keyframe(0), frame(1), frame(2)];
        let aligned = align_to_keyframe(frames);
        assert_eq!(aligned.len(), 3);
        assert!(aligned[0].is_keyframe);
    }

    // align_to_keyframe on a stream with no keyframes returns empty, so the
    // caller's is_empty() check catches it before the muxer.
    #[test]
    fn align_to_keyframe_no_keyframe_returns_empty() {
        let frames = vec![frame(0), frame(1), frame(2)];
        let aligned = align_to_keyframe(frames);
        assert!(aligned.is_empty());
    }

    /// The SPS and PPS in the avcC box of an H.264 MP4.
    fn avcc_parameter_sets(mp4: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let at = mp4.windows(4).position(|w| w == b"avcC").unwrap() + 4;
        let len = |i: usize| usize::from(u16::from_be_bytes([mp4[i], mp4[i + 1]]));
        let sps_len = len(at + 6);
        let sps = mp4[at + 8..at + 8 + sps_len].to_vec();
        let pps_at = at + 8 + sps_len + 1;
        let pps = mp4[pps_at + 2..pps_at + 2 + len(pps_at)].to_vec();
        (sps, pps)
    }

    #[test]
    fn annex_b_frames_become_a_playable_mp4() {
        let au = |nals: &[&[u8]]| -> Arc<[u8]> {
            nals.iter()
                .flat_map(|n| [&[0u8, 0, 0, 1][..], n].concat())
                .collect::<Vec<u8>>()
                .into()
        };
        // Real parameter sets, so the writer can read the picture size.
        let fixture = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/h264_64x64_2s.mp4"
        );
        let (sps, pps) = avcc_parameter_sets(&std::fs::read(fixture).unwrap());
        let frames = vec![
            TimestampedFrame {
                pts: Duration::from_millis(1000),
                data: au(&[&[0x09, 0xf0], &sps, &pps, &[0x65, 1, 2, 3]]),
                is_keyframe: true,
            },
            TimestampedFrame {
                pts: Duration::from_millis(1100),
                data: au(&[&[0x41, 4, 5]]),
                is_keyframe: false,
            },
        ];
        let out = std::env::temp_dir().join(format!("ring_clip_{}.mp4", uuid::Uuid::new_v4()));
        mux_to_mp4(frames, &out, "H264").unwrap();
        let mp4 = reeflow::mp4_inspect(&out).unwrap();
        assert_eq!(mp4.codec, Some(reeflow::Codec::H264));
        assert_eq!((mp4.width, mp4.height), (64, 64));
        assert_eq!(mp4.frames, 2);
        assert!(mp4.starts_with_keyframe);
        std::fs::remove_file(&out).ok();
    }

    #[test]
    fn a_clip_without_parameter_sets_fails() {
        let frames = vec![keyframe(1)];
        let out = std::env::temp_dir().join(format!("ring_clip_{}.mp4", uuid::Uuid::new_v4()));
        let err = mux_to_mp4(frames, &out, "H264").unwrap_err();
        assert!(err.to_string().contains("parameter sets"), "{err}");
        assert!(!out.exists());
    }
}
