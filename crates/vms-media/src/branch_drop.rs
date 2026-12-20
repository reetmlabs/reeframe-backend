//! Counting the frames a camera's consumers drop when they fall behind.
//!
//! A consumer that blocks would hold up the camera's stream for everyone
//! else, so one that cannot keep up drops frames instead and reports them
//! through [`DropReporter`].

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use prometheus::{IntCounter, IntCounterVec, Opts};
use uuid::Uuid;

/// Minimum time between two "dropping frames" warnings for one branch.
const WARN_INTERVAL: Duration = Duration::from_secs(10);

/// `vms_branch_dropped_frames_total{camera, branch}`, shared by every camera
/// in the process. Register it with a registry to expose it.
pub fn branch_dropped_frames() -> &'static IntCounterVec {
    static COUNTER: OnceLock<IntCounterVec> = OnceLock::new();
    COUNTER.get_or_init(|| {
        IntCounterVec::new(
            Opts::new(
                "vms_branch_dropped_frames_total",
                "Frames a camera's tee branch dropped because its consumer fell behind",
            ),
            &["camera", "branch"],
        )
        .expect("valid metric definition")
    })
}

/// Counts one branch's dropped frames and logs a warning at most once per
/// [`WARN_INTERVAL`], with the number dropped since the last warning.
pub(crate) struct DropReporter {
    camera_id: Uuid,
    branch: String,
    counter: IntCounter,
    pending: Mutex<(Option<Instant>, u64)>,
}

impl DropReporter {
    pub(crate) fn new(camera_id: Uuid, branch: &str) -> Arc<Self> {
        let counter =
            branch_dropped_frames().with_label_values(&[camera_id.to_string().as_str(), branch]);
        Arc::new(Self {
            camera_id,
            branch: branch.to_owned(),
            counter,
            pending: Mutex::new((None, 0)),
        })
    }

    pub(crate) fn dropped(&self, frames: u64) {
        self.counter.inc_by(frames);
        let mut pending = self.pending.lock().unwrap();
        pending.1 += frames;
        let due = pending.0.is_none_or(|at| at.elapsed() >= WARN_INTERVAL);
        if due {
            tracing::warn!(
                camera_id = %self.camera_id,
                branch = %self.branch,
                dropped = pending.1,
                "Branch is falling behind, dropping frames",
            );
            *pending = (Some(Instant::now()), 0);
        }
    }
}
