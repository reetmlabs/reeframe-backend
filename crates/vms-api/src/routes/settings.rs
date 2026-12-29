use std::collections::HashMap;
use std::path::PathBuf;

use salvo::prelude::*;
use serde::Serialize;
use serde_json::Value;
use vms_core::{setting_meta, SettingMeta, KNOWN_SETTINGS};
use vms_db::entities::setting;
use vms_engine::RetentionConfig;

use crate::{
    error::{parse_body, ApiError},
    state::AppState,
};

// -- Response DTO --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct SettingDto {
    pub key: &'static str,
    /// `None` if the setting is write-only (`auth.jwt_secret`) or hasn't
    /// been seeded into the DB yet.
    pub value: Option<Value>,
    pub hot: bool,
    pub pending_restart: bool,
}

fn to_dto(meta: &'static SettingMeta, row: Option<setting::Model>) -> SettingDto {
    let (value, pending_restart) = match row {
        Some(row) => {
            let value = if meta.sensitive {
                None
            } else {
                serde_json::from_str(&row.value).ok()
            };
            (value, row.pending_restart)
        }
        None => (None, false),
    };
    SettingDto {
        key: meta.key,
        value,
        hot: meta.hot,
        pending_restart,
    }
}

// -- Handlers --

/// GET /system/settings
#[endpoint]
pub async fn list_settings(depot: &mut Depot) -> Result<Json<Vec<SettingDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let mut out = Vec::with_capacity(KNOWN_SETTINGS.len());
    for meta in KNOWN_SETTINGS {
        let row = state.settings_repo.get(meta.key).await?;
        out.push(to_dto(meta, row));
    }
    Ok(Json(out))
}

/// PATCH /system/settings
///
/// Body is a `{key: value}` map. Unknown keys (including `database.url`/
/// `encryption_key`, which are never in `KNOWN_SETTINGS`) reject the whole
/// request before anything is written. `auth.jwt_secret` must be at least 32
/// bytes and goes to the daemon's secret file, never the database. Hot keys (currently the two
/// `recordings.*` retention settings) take effect immediately; every other key
/// is persisted with `pending_restart: true`.
#[endpoint(request_body = std::collections::HashMap<String, serde_json::Value>)]
pub async fn update_settings(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<SettingDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let mut body: HashMap<String, Value> = parse_body(req).await?;

    if body.is_empty() {
        return Err(ApiError::bad_request("no settings provided"));
    }

    let jwt_secret = body.remove(JWT_SECRET);
    check_keys(&body)?;

    if let Some(value) = body.get(super::audit::RETENTION_SETTING) {
        check_audit_retention(state, value)?;
    }

    if let Some(value) = &jwt_secret {
        let writer = state.jwt_secret_writer.as_ref().ok_or_else(|| {
            ApiError::conflict(
                "auth.jwt_secret is set in the config file or the environment, which wins; change it there",
            )
        })?;
        let secret = value
            .as_str()
            .ok_or_else(|| ApiError::bad_request("auth.jwt_secret: expected a string"))?;
        writer(secret).map_err(ApiError::bad_request)?;
    }

    for (key, value) in &body {
        let meta = setting_meta(key).expect("validated above");
        state
            .settings_repo
            .upsert(key, value.clone(), !meta.hot)
            .await?;
    }

    if body.contains_key("recordings.retention_days")
        || body.contains_key("recordings.retention_disk_threshold_percent")
    {
        apply_retention_now(state).await?;
    }

    let mut out = Vec::with_capacity(body.len() + 1);
    for key in body.keys() {
        let meta = setting_meta(key).expect("validated above");
        let row = state.settings_repo.get(key).await?;
        out.push(to_dto(meta, row));
    }
    if jwt_secret.is_some() {
        out.push(jwt_secret_dto());
    }
    Ok(Json(out))
}

/// Written to a file only the daemon can read, never to the database, and
/// used from the next start.
const JWT_SECRET: &str = "auth.jwt_secret";

fn jwt_secret_dto() -> SettingDto {
    SettingDto {
        key: JWT_SECRET,
        value: None,
        hot: false,
        pending_restart: true,
    }
}

fn check_keys(body: &HashMap<String, Value>) -> Result<(), ApiError> {
    for key in body.keys() {
        if setting_meta(key).is_none() {
            return Err(ApiError::bad_request(format!(
                "'{key}' is not a known dynamic setting"
            )));
        }
    }
    Ok(())
}

/// POST /system/config-file
///
/// Body is a raw TOML file in the same shape as `reeframe.toml`. Returns `400`
/// and changes nothing if it doesn't parse onto `AppConfig`. On success the
/// existing file is backed up (`<path>.bak-<timestamp>`), the upload replaces
/// it, and every known setting from the upload is synced into the `settings`
/// table the same way `PATCH /system/settings` does it.
#[endpoint]
pub async fn upload_config_file(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<SettingDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");

    let bytes = req
        .payload()
        .await
        .map_err(|e| ApiError::bad_request(format!("failed to read request body: {e}")))?
        .to_vec();

    let entries = (state.config_parser)(&bytes)
        .map_err(|e| ApiError::bad_request(format!("invalid config file: {e}")))?;

    if state.config_file_path.exists() {
        let backup_path = PathBuf::from(format!(
            "{}.bak-{}",
            state.config_file_path.display(),
            chrono::Utc::now().format("%Y%m%d%H%M%S")
        ));
        std::fs::copy(&state.config_file_path, &backup_path).map_err(|e| {
            ApiError::internal(format!("failed to back up existing config file: {e}"))
        })?;
    }
    std::fs::write(&state.config_file_path, &bytes)
        .map_err(|e| ApiError::internal(format!("failed to write uploaded config file: {e}")))?;

    if let Some((_, value)) = entries
        .iter()
        .find(|(key, _)| *key == super::audit::RETENTION_SETTING)
    {
        check_audit_retention(state, value)?;
    }

    for (key, value) in &entries {
        let meta = setting_meta(key).expect("entries come from KNOWN_SETTINGS");
        state
            .settings_repo
            .upsert(key, value.clone(), !meta.hot)
            .await?;
    }

    if entries.iter().any(|(key, _)| {
        *key == "recordings.retention_days" || *key == "recordings.retention_disk_threshold_percent"
    }) {
        apply_retention_now(state).await?;
    }

    let mut out = Vec::with_capacity(KNOWN_SETTINGS.len());
    for meta in KNOWN_SETTINGS {
        let row = state.settings_repo.get(meta.key).await?;
        out.push(to_dto(meta, row));
    }
    Ok(Json(out))
}

/// Rejects an activity log retention outside 1 day to the edition's limit;
/// past the limit with `pro_required`.
fn check_audit_retention(state: &AppState, value: &Value) -> Result<(), ApiError> {
    let days = value.as_u64().ok_or_else(|| {
        ApiError::bad_request(format!(
            "{}: expected a whole number of days",
            super::audit::RETENTION_SETTING
        ))
    })?;
    vms_core::audit::check_retention(state.audit_compliance.as_ref(), days)
        .map(|_| ())
        .map_err(super::audit::config_or_pro_error)
}

// -- Hot-apply --

/// Rebuild `RetentionConfig` from the stored values of both retention keys and
/// push it into the live poller. Both are read because
/// `StatMonitor::set_retention` replaces the whole config.
async fn apply_retention_now(state: &AppState) -> Result<(), ApiError> {
    let retention_days = current_number(state, "recordings.retention_days")
        .await?
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| ApiError::bad_request("retention_days: expected a non-negative integer"))?;

    let retention_disk_threshold_percent =
        current_number(state, "recordings.retention_disk_threshold_percent")
            .await?
            .as_f64()
            .ok_or_else(|| {
                ApiError::bad_request("retention_disk_threshold_percent: expected a number")
            })?;

    state.stat_monitor.set_retention(RetentionConfig {
        recording_repo: state.recording_repo.clone(),
        camera_repo: state.camera_repo.clone(),
        recording_dir: state.media_recording_dir.clone(),
        retention_days,
        retention_disk_threshold_percent,
    });
    Ok(())
}

async fn current_number(state: &AppState, key: &str) -> Result<Value, ApiError> {
    let row = state
        .settings_repo
        .get(key)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("setting '{key}' has no stored value")))?;
    serde_json::from_str(&row.value).map_err(|e| ApiError::bad_request(e.to_string()))
}
