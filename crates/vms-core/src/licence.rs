//! The edition the backend runs as. The Pro build supplies its own
//! [`Licence`]; Community has no licence and no Pro features.

use chrono::{DateTime, Utc};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Edition {
    Community,
    Pro,
}

/// What the running backend is licensed for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct LicenceInfo {
    pub edition: Edition,
    /// When the licence ends; `null` on Community or for a licence that
    /// doesn't expire.
    pub valid_until: Option<DateTime<Utc>>,
    /// The Pro feature ids it unlocks, such as `audit.export`.
    pub features: Vec<String>,
}

impl LicenceInfo {
    pub fn community() -> Self {
        Self {
            edition: Edition::Community,
            valid_until: None,
            features: Vec::new(),
        }
    }
}

/// The source of the licence, read whenever it is needed so a renewed
/// licence shows without a restart.
pub trait Licence: Send + Sync {
    fn info(&self) -> LicenceInfo;
}

/// Community: no licence.
pub struct CommunityLicence;

impl Licence for CommunityLicence {
    fn info(&self) -> LicenceInfo {
        LicenceInfo::community()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn community_has_no_licence_and_no_features() {
        assert_eq!(
            serde_json::to_value(CommunityLicence.info()).unwrap(),
            serde_json::json!({"edition": "community", "valid_until": null, "features": []})
        );
    }
}
