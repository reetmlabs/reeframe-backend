//! Raising system events (`vms_core::system_event`) from what the backend
//! observes. [`SystemMonitor`] turns periodic observations into events, once
//! per change; [`record`] stores them in the events table.

use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::licence::{Edition, LicenceInfo};
use vms_core::system_event::{Subject, SystemEvent, SystemEventKind};
use vms_db::EventsRepo;
use vms_media::CameraStatus;

/// When system events are raised.
#[derive(Debug, Clone)]
pub struct SystemEventSettings {
    /// How long a camera stream stays down before `camera_offline`, so a
    /// blip raises nothing.
    pub offline_after: Duration,
    /// `disk_low` below this share of free space on the recording disk.
    pub disk_low_percent: f64,
    /// `licence_expiring` this many days before a Pro licence ends.
    pub licence_warning_days: u32,
}

impl Default for SystemEventSettings {
    fn default() -> Self {
        Self {
            offline_after: Duration::from_secs(30),
            disk_low_percent: 5.0,
            licence_warning_days: 14,
        }
    }
}

/// `disk_recovered` needs this many percentage points over the threshold, so
/// free space hovering at the threshold doesn't raise an event every minute.
const DISK_HYSTERESIS_PERCENT: f64 = 1.0;

/// A camera, as the monitor sees it.
pub struct CameraObservation {
    pub id: Uuid,
    pub name: String,
    pub status: CameraStatus,
}

/// Remembers what was raised, so each change raises one event.
pub struct SystemMonitor {
    settings: SystemEventSettings,
    offline: HashSet<Uuid>,
    disk_low: bool,
    /// The licence end date a warning was raised for.
    licence_warned: Option<DateTime<Utc>>,
}

impl SystemMonitor {
    pub fn new(settings: SystemEventSettings) -> Self {
        Self {
            settings,
            offline: HashSet::new(),
            disk_low: false,
            licence_warned: None,
        }
    }

    /// Carries a low disk or a licence warning over a restart, from the
    /// newest stored events.
    pub fn resume(&mut self, disk_low: bool, licence_warned: Option<DateTime<Utc>>) {
        self.disk_low = disk_low;
        self.licence_warned = licence_warned;
    }

    pub fn settings(&self) -> &SystemEventSettings {
        &self.settings
    }

    /// `camera_offline` for a stream down longer than the debounce, and
    /// `camera_online` when one of those is live again.
    pub fn cameras(
        &mut self,
        now: DateTime<Utc>,
        cameras: &[CameraObservation],
    ) -> Vec<SystemEvent> {
        let debounce = chrono::Duration::from_std(self.settings.offline_after)
            .unwrap_or_else(|_| chrono::Duration::seconds(30));
        let seen: HashSet<Uuid> = cameras.iter().map(|c| c.id).collect();
        self.offline.retain(|id| seen.contains(id));
        let mut events = Vec::new();
        for cam in cameras {
            let subject = Subject::Camera {
                id: cam.id,
                name: cam.name.clone(),
            };
            let reported = self.offline.contains(&cam.id);
            match cam.status.down_since {
                Some(since) if !reported && now - since >= debounce => {
                    self.offline.insert(cam.id);
                    let error = cam.status.last_error.clone().unwrap_or_default();
                    let message = match error.as_str() {
                        "" => format!("Camera {} is offline", cam.name),
                        e => format!("Camera {} is offline: {e}", cam.name),
                    };
                    events.push(
                        SystemEvent::new(SystemEventKind::CameraOffline, subject, message)
                            .with_details(serde_json::json!({
                                "error": cam.status.last_error,
                                "down_since": since,
                            })),
                    );
                }
                None if reported && cam.status.live => {
                    self.offline.remove(&cam.id);
                    events.push(SystemEvent::new(
                        SystemEventKind::CameraOnline,
                        subject,
                        format!("Camera {} is back online", cam.name),
                    ));
                }
                // Nothing wants the stream any more (the camera was turned
                // off): forget it without an event.
                None if reported => {
                    self.offline.remove(&cam.id);
                }
                _ => {}
            }
        }
        events
    }

    /// `disk_low` when the recording disk's free space crosses under the
    /// threshold, `disk_recovered` when it is back over it.
    pub fn disk(&mut self, total_bytes: u64, available_bytes: u64) -> Option<SystemEvent> {
        if total_bytes == 0 {
            return None;
        }
        let free = available_bytes as f64 * 100.0 / total_bytes as f64;
        let threshold = self.settings.disk_low_percent;
        let details = serde_json::json!({
            "available_bytes": available_bytes,
            "total_bytes": total_bytes,
            "threshold_percent": threshold,
        });
        if !self.disk_low && free < threshold {
            self.disk_low = true;
            let message = format!(
                "The recording disk is low on space: {free:.1}% free ({} of {})",
                gib(available_bytes),
                gib(total_bytes)
            );
            return Some(
                SystemEvent::new(SystemEventKind::DiskLow, Subject::None, message)
                    .with_details(details),
            );
        }
        if self.disk_low && free >= threshold + DISK_HYSTERESIS_PERCENT {
            self.disk_low = false;
            let message = format!("The recording disk has space again: {free:.1}% free");
            return Some(
                SystemEvent::new(SystemEventKind::DiskRecovered, Subject::None, message)
                    .with_details(details),
            );
        }
        None
    }

    /// `licence_expiring` once per licence end date, within the warning
    /// period. Never on Community.
    pub fn licence(&mut self, now: DateTime<Utc>, licence: &LicenceInfo) -> Option<SystemEvent> {
        let until = match (licence.edition, licence.valid_until) {
            (Edition::Pro, Some(until)) => until,
            _ => return None,
        };
        let warning = chrono::Duration::days(i64::from(self.settings.licence_warning_days));
        if until - now > warning || self.licence_warned == Some(until) {
            return None;
        }
        self.licence_warned = Some(until);
        let days = (until - now).num_days();
        let message = if until <= now {
            "The Reeframe Pro licence has expired".to_owned()
        } else if days == 0 {
            "The Reeframe Pro licence expires today".to_owned()
        } else {
            format!("The Reeframe Pro licence expires in {days} days")
        };
        Some(
            SystemEvent::new(SystemEventKind::LicenceExpiring, Subject::None, message)
                .with_details(serde_json::json!({ "valid_until": until })),
        )
    }
}

/// The event for a pipeline run that ended with `error`.
pub fn pipeline_run_failed(id: Uuid, name: &str, run_id: Uuid, error: &str) -> SystemEvent {
    SystemEvent::new(
        SystemEventKind::PipelineRunFailed,
        Subject::Pipeline {
            id,
            name: name.to_owned(),
        },
        format!("Pipeline {name} failed: {error}"),
    )
    .with_details(serde_json::json!({ "run_id": run_id, "error": error }))
}

/// Stores every event that arrives, until the senders are gone.
pub async fn record(mut events: mpsc::UnboundedReceiver<SystemEvent>, repo: EventsRepo) {
    while let Some(event) = events.recv().await {
        tracing::info!(kind = event.kind.as_str(), message = %event.message, "System event");
        if let Err(e) = repo.record_system(&event).await {
            tracing::error!(kind = event.kind.as_str(), error = %e, "Failed to store a system event");
        }
    }
}

/// Total and available bytes of the filesystem that holds `dir`.
pub fn disk_space(dir: &Path) -> Option<(u64, u64)> {
    let path = std::fs::canonicalize(dir)
        .or_else(|_| std::path::absolute(dir))
        .ok()?;
    let disks = sysinfo::Disks::new_with_refreshed_list();
    let disk = disks
        .list()
        .iter()
        .filter(|d| path.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())?;
    Some((disk.total_space(), disk.available_space()))
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GB", bytes as f64 / 1e9)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cam(id: Uuid, live: bool, down_since: Option<DateTime<Utc>>) -> CameraObservation {
        CameraObservation {
            id,
            name: "Door".into(),
            status: CameraStatus {
                live,
                down_since,
                last_error: down_since.map(|_| "connection refused".into()),
                last_error_at: down_since,
                ..Default::default()
            },
        }
    }

    #[test]
    fn a_camera_goes_offline_after_the_debounce_and_back_online_once() {
        let mut m = SystemMonitor::new(SystemEventSettings::default());
        let id = Uuid::new_v4();
        let t0 = Utc::now();
        let at = |s| t0 + chrono::Duration::seconds(s);
        // A blip shorter than the debounce raises nothing.
        assert!(m.cameras(at(10), &[cam(id, false, Some(t0))]).is_empty());
        assert!(m.cameras(at(12), &[cam(id, true, None)]).is_empty());

        assert!(m
            .cameras(at(20), &[cam(id, false, Some(at(15)))])
            .is_empty());
        let off = m.cameras(at(50), &[cam(id, false, Some(at(15)))]);
        assert_eq!(off.len(), 1);
        assert_eq!(off[0].kind, SystemEventKind::CameraOffline);
        assert_eq!(off[0].message, "Camera Door is offline: connection refused");
        assert_eq!(off[0].details["error"], "connection refused");
        assert!(m
            .cameras(at(60), &[cam(id, false, Some(at(15)))])
            .is_empty());

        let on = m.cameras(at(70), &[cam(id, true, None)]);
        assert_eq!(on.len(), 1);
        assert_eq!(on[0].kind, SystemEventKind::CameraOnline);
        assert!(m.cameras(at(80), &[cam(id, true, None)]).is_empty());
    }

    #[test]
    fn a_camera_turned_off_while_offline_raises_nothing_more() {
        let mut m = SystemMonitor::new(SystemEventSettings::default());
        let id = Uuid::new_v4();
        let t0 = Utc::now();
        let later = t0 + chrono::Duration::seconds(60);
        assert_eq!(m.cameras(later, &[cam(id, false, Some(t0))]).len(), 1);
        assert!(m.cameras(later, &[cam(id, false, None)]).is_empty());
        assert!(m.cameras(later, &[cam(id, true, None)]).is_empty());
    }

    #[test]
    fn the_disk_raises_once_per_crossing_with_a_margin_to_recover() {
        let mut m = SystemMonitor::new(SystemEventSettings::default());
        assert!(m.disk(1000, 100).is_none());
        let low = m.disk(1000, 40).unwrap();
        assert_eq!(low.kind, SystemEventKind::DiskLow);
        assert_eq!(low.details["available_bytes"], 40);
        assert!(m.disk(1000, 30).is_none());
        // At the threshold, but not past the margin.
        assert!(m.disk(1000, 55).is_none());
        assert_eq!(
            m.disk(1000, 70).unwrap().kind,
            SystemEventKind::DiskRecovered
        );
        assert!(m.disk(1000, 80).is_none());
        assert!(m.disk(0, 0).is_none());

        let mut resumed = SystemMonitor::new(SystemEventSettings::default());
        resumed.resume(true, None);
        assert!(resumed.disk(1000, 10).is_none());
    }

    #[test]
    fn a_pro_licence_warns_once_within_the_period_and_community_never() {
        let mut m = SystemMonitor::new(SystemEventSettings::default());
        let now = Utc::now();
        let pro = |days| LicenceInfo {
            edition: Edition::Pro,
            valid_until: Some(now + chrono::Duration::days(days)),
            features: vec![],
        };
        assert!(m.licence(now, &LicenceInfo::community()).is_none());
        assert!(m.licence(now, &pro(30)).is_none());
        let soon = pro(10);
        let e = m.licence(now, &soon).unwrap();
        assert_eq!(e.kind, SystemEventKind::LicenceExpiring);
        assert!(e.message.contains("expires in"));
        assert!(m.licence(now, &soon).is_none());
        // A renewed licence that ends soon again warns again.
        assert!(m.licence(now, &pro(12)).is_some());
    }

    #[test]
    fn a_failed_run_names_its_pipeline() {
        let id = Uuid::new_v4();
        let e = pipeline_run_failed(id, "Night alarm", Uuid::new_v4(), "SMTP refused");
        assert_eq!(e.message, "Pipeline Night alarm failed: SMTP refused");
        assert_eq!(
            e.subject,
            Subject::Pipeline {
                id,
                name: "Night alarm".into()
            }
        );
    }
}
