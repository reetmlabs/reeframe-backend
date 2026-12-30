//! The activity log: the actions it records, and the seam for Pro.
//!
//! Every entry goes through an [`crate::AuditSink`]; Community stores them in
//! the backend's database with a fixed retention. [`AuditCompliance`] is what
//! the Pro build replaces: tamper-proof storage, long retention, export,
//! compliance reports and redaction. Community's [`CommunityAudit`] answers
//! each with the `pro_required` error.

use async_trait::async_trait;

use crate::{pro, VmsError};

/// How long the activity log keeps entries unless set otherwise.
pub const DEFAULT_RETENTION_DAYS: u32 = 90;

/// The longest retention Community allows; longer is Pro.
pub const COMMUNITY_MAX_RETENTION_DAYS: u32 = 90;

/// One action the activity log records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditAction {
    /// Stable name, such as `"camera.update"`.
    pub name: &'static str,
    /// What the desktop app shows.
    pub label: &'static str,
    /// The kind of target, such as `"camera"`.
    pub target_type: &'static str,
}

const fn action(name: &'static str, label: &'static str, target_type: &'static str) -> AuditAction {
    AuditAction {
        name,
        label,
        target_type,
    }
}

/// Every action the activity log records, in display order.
pub const ACTIONS: &[AuditAction] = &[
    action("auth.setup", "First admin created", "user"),
    action("auth.sign_in", "Signed in", "user"),
    action("auth.sign_out", "Signed out", "user"),
    action("auth.sign_out_everywhere", "Signed out everywhere", "user"),
    action("user.create", "User created", "user"),
    action("user.update", "User changed", "user"),
    action("user.delete", "User deleted", "user"),
    action("role.create", "Role created", "role"),
    action("role.update", "Role changed", "role"),
    action("role.delete", "Role deleted", "role"),
    action("api_key.create", "API key created", "api_key"),
    action("api_key.delete", "API key revoked", "api_key"),
    action("camera.create", "Camera added", "camera"),
    action("camera.update", "Camera changed", "camera"),
    action("camera.delete", "Camera deleted", "camera"),
    action("live.view", "Live view started", "camera"),
    action(
        "live.session_start",
        "Remote viewing session started",
        "session",
    ),
    action("playback.view", "Playback started", "camera"),
    action("recording.start", "Recording started", "camera"),
    action("recording.stop", "Recording stopped", "camera"),
    action("retention.update", "Retention changed", "camera"),
    action("ptz.move", "Camera moved (PTZ)", "camera"),
    action("ptz.preset_save", "PTZ preset saved", "camera"),
    action("event.acknowledge", "Event acknowledged", "event"),
    action("recording.export", "Export started", "export"),
    action("export.download", "Export downloaded", "export"),
    action("clip.download", "Clip downloaded", "recording"),
    action("pipeline.create", "Pipeline created", "pipeline"),
    action("pipeline.update", "Pipeline changed", "pipeline"),
    action("pipeline.delete", "Pipeline deleted", "pipeline"),
    action("pipeline.run", "Pipeline run", "pipeline"),
    action("source.create", "Source added", "source"),
    action("source.update", "Source changed", "source"),
    action("source.delete", "Source deleted", "source"),
    action("destination.create", "Destination added", "destination"),
    action("destination.update", "Destination changed", "destination"),
    action("destination.delete", "Destination deleted", "destination"),
    action("settings.update", "Settings changed", "settings"),
    action("settings.import", "Config file uploaded", "settings"),
    action(
        "restream.credentials_read",
        "Restream credentials read",
        "restream",
    ),
    action("talk.start", "Talk started", "camera"),
    action("talk.stop", "Talk stopped", "camera"),
    action("site.pair", "Site paired with a Coordinator", "site"),
    action(
        "audit.settings_update",
        "Activity log settings changed",
        "audit",
    ),
    action("audit.export", "Activity log export requested", "audit"),
    action("audit.reports", "Compliance reports requested", "audit"),
    action("audit.redact", "Redaction requested", "audit"),
];

/// The action named `name`.
pub fn find_action(name: &str) -> Option<&'static AuditAction> {
    ACTIONS.iter().find(|a| a.name == name)
}

/// What `POST /audit/export` takes: the filters of `GET /audit/events`, all
/// optional, and the file format.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AuditExportRequest {
    pub from: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub to: Option<chrono::DateTime<chrono::FixedOffset>>,
    /// A user id, or a user name as the entry shows it.
    pub user: Option<String>,
    /// One action name, or several separated by commas.
    pub action: Option<String>,
    pub target_type: Option<String>,
    pub target_id: Option<String>,
    /// `success`, `denied` or `failed`.
    pub result: Option<String>,
    /// Text in the user name, action, target or client address.
    pub q: Option<String>,
    #[serde(default)]
    pub format: ExportFormat,
}

/// The file an activity log export produces.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    #[default]
    Csv,
    Json,
}

/// What `POST /audit/redactions` takes: the entries whose details to redact.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct RedactionRequest {
    pub event_ids: Vec<uuid::Uuid>,
}

/// The most entries one redaction names.
pub const MAX_REDACTION_IDS: usize = 1000;

impl AuditExportRequest {
    /// Checks the values a type can't: the result and the time range.
    pub fn check(&self) -> Result<(), VmsError> {
        if let Some(r) = &self.result {
            if crate::AuditOutcome::parse(r).is_none() {
                return Err(VmsError::Config(
                    "result: expected success, denied or failed".into(),
                ));
            }
        }
        if let (Some(from), Some(to)) = (self.from, self.to) {
            if from >= to {
                return Err(VmsError::Config("from must be earlier than to".into()));
            }
        }
        Ok(())
    }
}

impl RedactionRequest {
    pub fn check(&self) -> Result<(), VmsError> {
        if self.event_ids.is_empty() || self.event_ids.len() > MAX_REDACTION_IDS {
            return Err(VmsError::Config(format!(
                "event_ids: expected 1 to {MAX_REDACTION_IDS} ids"
            )));
        }
        Ok(())
    }
}

/// An activity log export, sent as a file download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditExportFile {
    /// Such as `activity-log-2026-12-01.csv`.
    pub file_name: String,
    /// `text/csv`, or `application/json` for a JSON array of entries shaped
    /// like those of `GET /audit/events`.
    pub content_type: String,
    pub body: Vec<u8>,
}

/// The compliance reports the Pro build generated.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct ComplianceReports {
    /// Newest first.
    pub reports: Vec<ComplianceReport>,
}

/// One compliance report over a period of the activity log.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct ComplianceReport {
    pub id: String,
    pub title: String,
    pub from: chrono::DateTime<chrono::Utc>,
    pub to: chrono::DateTime<chrono::Utc>,
    pub generated_at: chrono::DateTime<chrono::Utc>,
    /// Where to download it, relative to the API.
    pub download_url: String,
}

/// The activity log features the Pro build provides. Community's
/// [`CommunityAudit`] keeps the fixed retention and refuses the rest with
/// the `pro_required` error.
#[async_trait]
pub trait AuditCompliance: Send + Sync {
    /// The longest retention allowed, in days.
    fn max_retention_days(&self) -> u32;

    /// Whether entries are stored so they can't be changed unnoticed.
    fn tamper_proof(&self) -> bool;

    async fn export(&self, request: &AuditExportRequest) -> Result<AuditExportFile, VmsError>;

    async fn reports(&self) -> Result<ComplianceReports, VmsError>;

    async fn redact(&self, request: &RedactionRequest) -> Result<serde_json::Value, VmsError>;
}

/// The Community activity log: a plain, fixed history.
pub struct CommunityAudit;

#[async_trait]
impl AuditCompliance for CommunityAudit {
    fn max_retention_days(&self) -> u32 {
        COMMUNITY_MAX_RETENTION_DAYS
    }

    fn tamper_proof(&self) -> bool {
        false
    }

    async fn export(&self, _request: &AuditExportRequest) -> Result<AuditExportFile, VmsError> {
        Err(pro::AUDIT_EXPORT.error())
    }

    async fn reports(&self) -> Result<ComplianceReports, VmsError> {
        Err(pro::AUDIT_REPORTS.error())
    }

    async fn redact(&self, _request: &RedactionRequest) -> Result<serde_json::Value, VmsError> {
        Err(pro::AUDIT_REDACTION.error())
    }
}

/// Checks a requested retention against what `compliance` allows: at least
/// one day, and past the limit the `pro_required` error.
pub fn check_retention(compliance: &dyn AuditCompliance, days: u64) -> Result<u32, VmsError> {
    if days == 0 {
        return Err(VmsError::Config(
            "audit.retention_days must be at least 1".into(),
        ));
    }
    if days > u64::from(compliance.max_retention_days()) {
        return Err(pro::AUDIT_LONG_RETENTION.error());
    }
    Ok(days as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_names_are_unique_and_labelled() {
        let mut names: Vec<_> = ACTIONS.iter().map(|a| a.name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), ACTIONS.len());
        assert!(ACTIONS.iter().all(|a| !a.label.is_empty()));
        assert_eq!(find_action("pipeline.run").unwrap().target_type, "pipeline");
    }

    #[tokio::test]
    async fn community_refuses_the_pro_features_with_pro_required() {
        let c = CommunityAudit;
        for (result, feature) in [
            (
                c.export(&AuditExportRequest::default()).await.map(|_| ()),
                "audit.export",
            ),
            (c.reports().await.map(|_| ()), "audit.compliance_reports"),
            (
                c.redact(&RedactionRequest {
                    event_ids: vec![uuid::Uuid::new_v4()],
                })
                .await
                .map(|_| ()),
                "audit.redaction",
            ),
        ] {
            match result {
                Err(VmsError::ProRequired { feature: f, .. }) => assert_eq!(f, feature),
                other => panic!("{feature}: {other:?}"),
            }
        }
        assert!(!c.tamper_proof());
    }

    #[test]
    fn pro_request_bodies_parse_and_check() {
        let export: AuditExportRequest = serde_json::from_value(serde_json::json!({
            "from": "2026-12-01T00:00:00Z",
            "action": "camera.update,camera.delete",
            "result": "denied",
            "q": "door",
            "format": "json"
        }))
        .unwrap();
        assert_eq!(export.format, ExportFormat::Json);
        assert!(export.check().is_ok());
        let default: AuditExportRequest = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(default.format, ExportFormat::Csv);
        for bad in [
            serde_json::json!({"format": "pdf"}),
            serde_json::json!({"colour": "red"}),
            serde_json::json!({"from": "yesterday"}),
        ] {
            assert!(serde_json::from_value::<AuditExportRequest>(bad).is_err());
        }
        let maybe = AuditExportRequest {
            result: Some("maybe".into()),
            ..Default::default()
        };
        assert!(maybe.check().is_err());
        let none = RedactionRequest { event_ids: vec![] };
        assert!(none.check().is_err());
    }

    #[test]
    fn retention_is_one_day_to_the_limit_and_longer_needs_pro() {
        assert_eq!(check_retention(&CommunityAudit, 30).unwrap(), 30);
        assert_eq!(check_retention(&CommunityAudit, 90).unwrap(), 90);
        assert!(matches!(
            check_retention(&CommunityAudit, 0),
            Err(VmsError::Config(_))
        ));
        assert!(matches!(
            check_retention(&CommunityAudit, 365),
            Err(VmsError::ProRequired { .. })
        ));
    }
}
