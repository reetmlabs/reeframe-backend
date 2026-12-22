//! Raises system events: checks the cameras, the recording disk and the
//! licence every few seconds, and stores what the checks and the pipeline
//! executor raise.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use vms_core::licence::Licence;
use vms_core::system_event::{SystemEvent, SystemEventKind};
use vms_db::{CameraRepo, EventsRepo};
use vms_engine::system_events::{disk_space, record, CameraObservation};
use vms_engine::{SystemEventSettings, SystemMonitor};
use vms_media::MediaManager;

const EVERY: Duration = Duration::from_secs(10);

pub struct Sources {
    pub media: Arc<MediaManager>,
    pub cameras: CameraRepo,
    pub events: EventsRepo,
    pub recording_dir: PathBuf,
    pub licence: Arc<dyn Licence>,
}

/// Starts the checks and the store; the sender takes events raised
/// elsewhere, such as failed pipeline runs.
pub fn start(
    settings: SystemEventSettings,
    sources: Sources,
) -> mpsc::UnboundedSender<SystemEvent> {
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(record(rx, sources.events.clone()));
    let checks = tx.clone();
    tokio::spawn(async move {
        let mut monitor = SystemMonitor::new(settings);
        resume(&mut monitor, &sources.events).await;
        let mut every = tokio::time::interval(EVERY);
        loop {
            every.tick().await;
            for event in check(&mut monitor, &sources).await {
                if checks.send(event).is_err() {
                    return;
                }
            }
        }
    });
    tx
}

async fn resume(monitor: &mut SystemMonitor, events: &EventsRepo) {
    let latest = |kinds: &'static [SystemEventKind]| async move {
        events.latest_of(kinds).await.ok().flatten()
    };
    let disk_low = latest(&[SystemEventKind::DiskLow, SystemEventKind::DiskRecovered])
        .await
        .is_some_and(|e| e.event_type == SystemEventKind::DiskLow.as_str());
    let licence_warned = latest(&[SystemEventKind::LicenceExpiring])
        .await
        .and_then(|e| e.payload.get("valid_until").cloned())
        .and_then(|v| serde_json::from_value(v).ok());
    monitor.resume(disk_low, licence_warned);
}

async fn check(monitor: &mut SystemMonitor, s: &Sources) -> Vec<SystemEvent> {
    let now = chrono::Utc::now();
    let mut statuses = s.media.camera_statuses();
    let mut events = Vec::new();
    match s.cameras.list().await {
        Ok(cameras) => {
            let observed: Vec<CameraObservation> = cameras
                .into_iter()
                .filter_map(|c| {
                    Some(CameraObservation {
                        status: statuses.remove(&c.id)?,
                        id: c.id,
                        name: c.name,
                    })
                })
                .collect();
            events.extend(monitor.cameras(now, &observed));
        }
        Err(e) => tracing::warn!(error = %e, "System events: cannot list the cameras"),
    }
    let dir = s.recording_dir.clone();
    if let Ok(Some((total, available))) =
        tokio::task::spawn_blocking(move || disk_space(&dir)).await
    {
        events.extend(monitor.disk(total, available));
    }
    events.extend(monitor.licence(now, &s.licence.info()));
    events
}
