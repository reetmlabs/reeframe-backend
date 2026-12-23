//! The edition the backend runs as. The Pro build supplies its own
//! [`License`]; Community has no license and no Pro features.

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
pub struct LicenseInfo {
    pub edition: Edition,
    /// When the license ends; `null` on Community or for a license that
    /// doesn't expire.
    pub valid_until: Option<DateTime<Utc>>,
    /// The Pro feature ids it unlocks, such as `audit.export`. Multi-site
    /// limits belong to the Coordinator and are never listed here.
    pub features: Vec<String>,
}

impl LicenseInfo {
    pub fn community() -> Self {
        Self {
            edition: Edition::Community,
            valid_until: None,
            features: Vec::new(),
        }
    }
}

/// The source of the license, read whenever it is needed so a renewed
/// license shows without a restart.
pub trait License: Send + Sync {
    fn info(&self) -> LicenseInfo;
}

/// Community: no license.
pub struct CommunityLicense;

impl License for CommunityLicense {
    fn info(&self) -> LicenseInfo {
        LicenseInfo::community()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn community_has_no_license_and_no_features() {
        assert_eq!(
            serde_json::to_value(CommunityLicense.info()).unwrap(),
            serde_json::json!({"edition": "community", "valid_until": null, "features": []})
        );
    }
}
