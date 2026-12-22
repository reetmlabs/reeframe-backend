//! Events the backend raises about itself: cameras going offline and back,
//! the recording disk running low, failed pipeline runs and an expiring
//! licence. They are stored with the camera events, so they appear in the
//! events list and can be acknowledged.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// What happened. Stored as the event's `event_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SystemEventKind {
    /// The camera's stream was lost for longer than the debounce.
    CameraOffline,
    /// The camera's stream is back after a `camera_offline`.
    CameraOnline,
    /// The recording disk's free space fell under the threshold.
    DiskLow,
    /// The recording disk's free space is back over the threshold.
    DiskRecovered,
    /// A pipeline run ended with an error.
    PipelineRunFailed,
    /// The Pro licence expires within the warning period.
    LicenceExpiring,
}

impl SystemEventKind {
    pub const ALL: [Self; 6] = [
        Self::CameraOffline,
        Self::CameraOnline,
        Self::DiskLow,
        Self::DiskRecovered,
        Self::PipelineRunFailed,
        Self::LicenceExpiring,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::CameraOffline => "camera_offline",
            Self::CameraOnline => "camera_online",
            Self::DiskLow => "disk_low",
            Self::DiskRecovered => "disk_recovered",
            Self::PipelineRunFailed => "pipeline_run_failed",
            Self::LicenceExpiring => "licence_expiring",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.as_str() == s)
    }

    pub fn severity(self) -> Severity {
        match self {
            Self::CameraOffline | Self::PipelineRunFailed => Severity::Error,
            Self::DiskLow | Self::LicenceExpiring => Severity::Warning,
            Self::CameraOnline | Self::DiskRecovered => Severity::Info,
        }
    }
}

/// How much an event matters. Camera analytics events are `info`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    #[default]
    Info,
    Warning,
    Error,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Error => "error",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        [Self::Info, Self::Warning, Self::Error]
            .into_iter()
            .find(|v| v.as_str() == s)
    }
}

/// What an event is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subject {
    Camera { id: Uuid, name: String },
    Pipeline { id: Uuid, name: String },
    None,
}

/// A system event, before it is stored.
#[derive(Debug, Clone, PartialEq)]
pub struct SystemEvent {
    pub kind: SystemEventKind,
    pub subject: Subject,
    /// One line for people, such as "Camera Door is offline: connection refused".
    pub message: String,
    /// The kind's own fields, such as `error` or `available_bytes`.
    pub details: serde_json::Value,
    pub occurred_at: DateTime<Utc>,
}

impl SystemEvent {
    pub fn new(kind: SystemEventKind, subject: Subject, message: impl Into<String>) -> Self {
        Self {
            kind,
            subject,
            message: message.into(),
            details: serde_json::json!({}),
            occurred_at: Utc::now(),
        }
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = details;
        self
    }

    pub fn severity(&self) -> Severity {
        self.kind.severity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_round_trip_through_their_names() {
        for kind in SystemEventKind::ALL {
            assert_eq!(SystemEventKind::parse(kind.as_str()), Some(kind));
            assert_eq!(serde_json::to_value(kind).unwrap(), kind.as_str());
        }
        assert_eq!(SystemEventKind::parse("motion_detected"), None);
        assert_eq!(Severity::parse("warning"), Some(Severity::Warning));
    }
}
