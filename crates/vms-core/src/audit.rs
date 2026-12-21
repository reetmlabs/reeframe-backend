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
    action("user.create", "User created", "user"),
    action("user.update", "User changed", "user"),
    action("user.delete", "User deleted", "user"),
    action("api_key.create", "API key created", "api_key"),
    action("api_key.delete", "API key revoked", "api_key"),
    action("camera.create", "Camera added", "camera"),
    action("camera.update", "Camera changed", "camera"),
    action("camera.delete", "Camera deleted", "camera"),
    action("recording.start", "Recording started", "camera"),
    action("recording.stop", "Recording stopped", "camera"),
    action("retention.update", "Retention changed", "camera"),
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

/// The activity log features the Pro build provides. Community's
/// [`CommunityAudit`] keeps the fixed retention and refuses the rest with
/// the `pro_required` error. Request and response bodies are left to the
/// implementation.
#[async_trait]
pub trait AuditCompliance: Send + Sync {
    /// The longest retention allowed, in days.
    fn max_retention_days(&self) -> u32;

    /// Whether entries are stored so they can't be changed unnoticed.
    fn tamper_proof(&self) -> bool;

    async fn export(&self, request: serde_json::Value) -> Result<serde_json::Value, VmsError>;

    async fn reports(&self) -> Result<serde_json::Value, VmsError>;

    async fn redact(&self, request: serde_json::Value) -> Result<serde_json::Value, VmsError>;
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

    async fn export(&self, _request: serde_json::Value) -> Result<serde_json::Value, VmsError> {
        Err(pro::AUDIT_EXPORT.error())
    }

    async fn reports(&self) -> Result<serde_json::Value, VmsError> {
        Err(pro::AUDIT_REPORTS.error())
    }

    async fn redact(&self, _request: serde_json::Value) -> Result<serde_json::Value, VmsError> {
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
            (c.export(serde_json::json!({})).await, "audit.export"),
            (c.reports().await, "audit.compliance_reports"),
            (c.redact(serde_json::json!({})).await, "audit.redaction"),
        ] {
            match result {
                Err(VmsError::ProRequired { feature: f, .. }) => assert_eq!(f, feature),
                other => panic!("{feature}: {other:?}"),
            }
        }
        assert!(!c.tamper_proof());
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
