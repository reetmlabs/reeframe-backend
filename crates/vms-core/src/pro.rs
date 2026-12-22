//! Features only the Pro build has. On Community their endpoints stay in the
//! API and answer with one stable error, so the desktop app shows every
//! feature and the backend decides:
//!
//! ```text
//! HTTP 403 {"code": "pro_required", "message": "...", "feature": "audit.export",
//!           "learn_more_url": "..."}   (learn_more_url only when set)
//! ```

use crate::VmsError;

/// A Pro-gated feature: its stable id and the text the app shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProFeature {
    pub id: &'static str,
    pub message: &'static str,
}

impl ProFeature {
    /// The error a Community build answers with.
    pub fn error(self) -> VmsError {
        VmsError::ProRequired {
            feature: self.id.to_owned(),
            message: self.message.to_owned(),
        }
    }
}

/// Exporting the activity log.
pub const AUDIT_EXPORT: ProFeature = ProFeature {
    id: "audit.export",
    message: "Exporting the activity log requires Reeframe Pro.",
};

/// Compliance reports built from the activity log.
pub const AUDIT_REPORTS: ProFeature = ProFeature {
    id: "audit.compliance_reports",
    message: "Compliance reports require Reeframe Pro.",
};

/// Redacting entries of the activity log.
pub const AUDIT_REDACTION: ProFeature = ProFeature {
    id: "audit.redaction",
    message: "Redacting the activity log requires Reeframe Pro.",
};

/// Keeping the activity log longer than Community's limit.
pub const AUDIT_LONG_RETENTION: ProFeature = ProFeature {
    id: "audit.long_retention",
    message: "Keeping the activity log longer than 90 days requires Reeframe Pro.",
};

/// Roles beyond the four fixed ones: creating, editing and deleting them.
pub const ROLES_CUSTOM: ProFeature = ProFeature {
    id: "roles.custom",
    message: "Custom roles require Reeframe Pro.",
};

/// Every Pro feature the backend gates, for documentation and tests.
pub const ALL: &[ProFeature] = &[
    AUDIT_EXPORT,
    AUDIT_REPORTS,
    AUDIT_REDACTION,
    AUDIT_LONG_RETENTION,
    ROLES_CUSTOM,
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feature_ids_are_unique_and_messages_name_pro() {
        let mut ids: Vec<_> = ALL.iter().map(|f| f.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), ALL.len());
        assert!(ALL.iter().all(|f| f.message.contains("Reeframe Pro")));
    }
}
