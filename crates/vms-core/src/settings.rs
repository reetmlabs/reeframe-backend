//! The registry of dynamically-configurable settings.
//!
//! Every setting here can be overridden at runtime via `PATCH
//! /system/settings` or a config-file upload, in addition to the startup
//! config file and env vars. `database.url` and `encryption_key` are absent
//! because both are needed before the DB connection that would store them
//! exists, and `auth.jwt_secret` because secrets are never stored in the DB.
//! [`STARTUP_ONLY_SETTINGS`] are absent because they decide how the daemon
//! starts, so only the machine's own config file and environment set them.

/// Metadata for one dynamically-configurable setting.
pub struct SettingMeta {
    /// Dotted config-key path, matching the `AppConfig` field it maps to
    /// (e.g. `"recordings.retention_days"`).
    pub key: &'static str,
    /// `true` if a change takes effect without a restart: the two recording
    /// retention settings, pushed into the running `StatMonitor` via
    /// `set_retention`, and `audit.retention_days`, which the activity log's
    /// purge reads each time it runs. Other settings are read at
    /// construction time, so changes apply on the next startup.
    pub hot: bool,
    /// `true` if the value is write-only and never returned by `GET
    /// /system/settings`.
    pub sensitive: bool,
}

pub const KNOWN_SETTINGS: &[SettingMeta] = &[
    SettingMeta {
        key: "recordings.retention_days",
        hot: true,
        sensitive: false,
    },
    SettingMeta {
        key: "recordings.retention_disk_threshold_percent",
        hot: true,
        sensitive: false,
    },
    SettingMeta {
        key: "audit.retention_days",
        hot: true,
        sensitive: false,
    },
    SettingMeta {
        key: "recordings.timezone",
        hot: false,
        sensitive: false,
    },
    SettingMeta {
        key: "media.chunk_duration_secs",
        hot: false,
        sensitive: false,
    },
    SettingMeta {
        key: "media.thumbnail_interval_secs",
        hot: false,
        sensitive: false,
    },
    SettingMeta {
        key: "media.recording_dir",
        hot: false,
        sensitive: false,
    },
    SettingMeta {
        key: "auth.access_token_ttl_secs",
        hot: false,
        sensitive: false,
    },
    SettingMeta {
        key: "auth.refresh_token_ttl_secs",
        hot: false,
        sensitive: false,
    },
];

/// Settings older versions stored in the database, now read only from the
/// config file and environment at startup. A stored value is warned about and dropped.
pub const STARTUP_ONLY_SETTINGS: &[&str] = &["auth.mode", "api.bind", "rtsp.bind", "log_level"];

/// Look up a known setting's metadata by key. Returns `None` both for unknown
/// keys and for the bootstrap-only `database.url` and `encryption_key`, so
/// callers reject them the same way.
pub fn setting_meta(key: &str) -> Option<&'static SettingMeta> {
    KNOWN_SETTINGS.iter().find(|s| s.key == key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_key_resolves() {
        let meta = setting_meta("recordings.retention_days").expect("known key");
        assert!(meta.hot);
        assert!(!meta.sensitive);
    }

    #[test]
    fn secrets_are_never_stored_settings() {
        assert!(setting_meta("database.url").is_none());
        assert!(setting_meta("encryption_key").is_none());
        assert!(setting_meta("auth.jwt_secret").is_none());
    }

    #[test]
    fn startup_only_settings_cannot_be_changed_at_runtime() {
        for key in STARTUP_ONLY_SETTINGS {
            assert!(setting_meta(key).is_none(), "{key}");
        }
    }

    #[test]
    fn unknown_key_returns_none() {
        assert!(setting_meta("nonexistent.key").is_none());
    }

    #[test]
    fn every_key_is_unique() {
        let mut keys: Vec<&str> = KNOWN_SETTINGS.iter().map(|s| s.key).collect();
        let before = keys.len();
        keys.sort();
        keys.dedup();
        assert_eq!(before, keys.len(), "duplicate key in KNOWN_SETTINGS");
    }
}
