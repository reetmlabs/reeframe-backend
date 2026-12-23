//! Whether each held camera's main stream delivers video, its last error,
//! and its measured frame rate and bitrate, for system events and the health
//! endpoint.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use uuid::Uuid;

/// A camera's main stream, as last reported.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CameraStatus {
    /// Video flows.
    pub live: bool,
    /// When the stream went down, while it is wanted and still down.
    pub down_since: Option<DateTime<Utc>>,
    /// The last reason the stream failed, kept after it recovers.
    pub last_error: Option<String>,
    pub last_error_at: Option<DateTime<Utc>>,
    /// Frames per second over the last few seconds; `None` without video.
    pub fps: Option<f64>,
    /// Kilobits per second of video over the last few seconds.
    pub bitrate_kbps: Option<f64>,
}

/// Rates are measured over windows of this length.
const WINDOW: Duration = Duration::from_secs(2);
/// Rates older than this are stale: the video stopped.
const STALE: Duration = Duration::from_secs(5);

/// Counts a stream's frames and bytes.
#[derive(Default)]
pub(crate) struct Meter {
    window: Mutex<Window>,
}

#[derive(Default)]
struct Window {
    start: Option<Instant>,
    frames: u32,
    bytes: u64,
    /// The rates of the last full window, and when it ended.
    rates: Option<(f64, f64, Instant)>,
}

impl Meter {
    pub(crate) fn frame(&self, bytes: usize) {
        self.frame_at(bytes, Instant::now());
    }

    fn frame_at(&self, bytes: usize, now: Instant) {
        let mut w = self.window.lock().unwrap_or_else(|e| e.into_inner());
        let start = *w.start.get_or_insert(now);
        w.frames += 1;
        w.bytes += bytes as u64;
        let elapsed = now.duration_since(start);
        if elapsed >= WINDOW {
            let secs = elapsed.as_secs_f64();
            let fps = f64::from(w.frames - 1) / secs;
            let kbps = (w.bytes - bytes as u64) as f64 * 8.0 / secs / 1000.0;
            *w = Window {
                start: Some(now),
                frames: 1,
                bytes: bytes as u64,
                rates: Some((fps, kbps, now)),
            };
        }
    }

    /// Frames per second and kilobits per second, while video flows.
    fn rates_at(&self, now: Instant) -> Option<(f64, f64)> {
        let w = self.window.lock().unwrap_or_else(|e| e.into_inner());
        let (fps, kbps, at) = w.rates?;
        (now.duration_since(at) < STALE).then_some((round1(fps), round1(kbps)))
    }
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

#[derive(Default)]
pub(crate) struct CameraStatuses {
    cameras: Mutex<HashMap<Uuid, CameraStatus>>,
    meters: Mutex<HashMap<Uuid, Arc<Meter>>>,
}

impl CameraStatuses {
    fn update(&self, camera_id: Uuid, f: impl FnOnce(&mut CameraStatus)) {
        let mut cameras = self.cameras.lock().unwrap_or_else(|e| e.into_inner());
        f(cameras.entry(camera_id).or_default());
    }

    pub(crate) fn live(&self, camera_id: Uuid) {
        self.update(camera_id, |s| {
            s.live = true;
            s.down_since = None;
        });
    }

    pub(crate) fn down(&self, camera_id: Uuid, reason: &str, now: DateTime<Utc>) {
        self.update(camera_id, |s| {
            s.live = false;
            s.down_since.get_or_insert(now);
            s.last_error = Some(reason.to_owned());
            s.last_error_at = Some(now);
        });
    }

    /// An error that doesn't take a running stream down, such as a stream
    /// that couldn't be opened at all.
    pub(crate) fn error(&self, camera_id: Uuid, reason: &str, now: DateTime<Utc>) {
        self.update(camera_id, |s| {
            s.last_error = Some(reason.to_owned());
            s.last_error_at = Some(now);
        });
    }

    /// Nothing wants the stream any more: it is neither live nor down.
    pub(crate) fn closed(&self, camera_id: Uuid) {
        self.update(camera_id, |s| {
            s.live = false;
            s.down_since = None;
        });
    }

    /// A new meter for the camera's main stream, replacing any before.
    pub(crate) fn meter(&self, camera_id: Uuid) -> Arc<Meter> {
        let meter = Arc::new(Meter::default());
        self.meters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(camera_id, meter.clone());
        meter
    }

    pub(crate) fn drop_meter(&self, camera_id: Uuid) {
        self.meters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&camera_id);
    }

    fn with_rates(&self, camera_id: Uuid, mut status: CameraStatus) -> CameraStatus {
        let meters = self.meters.lock().unwrap_or_else(|e| e.into_inner());
        let rates = meters
            .get(&camera_id)
            .and_then(|m| m.rates_at(Instant::now()));
        status.fps = rates.map(|r| r.0);
        status.bitrate_kbps = rates.map(|r| r.1);
        status
    }

    pub(crate) fn get(&self, camera_id: Uuid) -> CameraStatus {
        let status = {
            let cameras = self.cameras.lock().unwrap_or_else(|e| e.into_inner());
            cameras.get(&camera_id).cloned().unwrap_or_default()
        };
        self.with_rates(camera_id, status)
    }

    pub(crate) fn all(&self) -> HashMap<Uuid, CameraStatus> {
        let cameras = self
            .cameras
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        cameras
            .into_iter()
            .map(|(id, s)| (id, self.with_rates(id, s)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_goes_down_keeps_its_first_down_time_and_its_error_after_recovering() {
        let s = CameraStatuses::default();
        let cam = Uuid::new_v4();
        let t0 = Utc::now();
        let t1 = t0 + chrono::Duration::seconds(5);
        s.live(cam);
        assert!(s.get(cam).live);
        s.down(cam, "refused", t0);
        s.down(cam, "timeout", t1);
        let st = s.get(cam);
        assert!(!st.live);
        assert_eq!(st.down_since, Some(t0));
        assert_eq!(st.last_error.as_deref(), Some("timeout"));
        assert_eq!(st.last_error_at, Some(t1));
        s.live(cam);
        let st = s.get(cam);
        assert_eq!(st.down_since, None);
        assert_eq!(st.last_error.as_deref(), Some("timeout"));
        s.down(cam, "x", t1);
        s.closed(cam);
        assert_eq!(s.get(cam).down_since, None);
        assert_eq!(s.get(Uuid::new_v4()), CameraStatus::default());
    }

    #[test]
    fn the_meter_measures_frames_and_bits_per_second_and_goes_stale() {
        let m = Meter::default();
        let t0 = Instant::now();
        // 25 fps of 5000-byte frames for a little over one window.
        for i in 0..=50u32 {
            m.frame_at(5000, t0 + Duration::from_millis(u64::from(i) * 40));
        }
        let (fps, kbps) = m.rates_at(t0 + Duration::from_secs(2)).unwrap();
        assert_eq!(fps, 25.0);
        assert_eq!(kbps, 1000.0);
        assert!(m.rates_at(t0 + Duration::from_secs(8)).is_none());
        assert!(Meter::default().rates_at(t0).is_none());
    }
}
