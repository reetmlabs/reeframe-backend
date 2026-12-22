//! System health and the daemon's recent log (`health.read`: Admin, Auditor,
//! Operator), and PTZ control (`ptz.control`: Admin, Operator).

use std::sync::LazyLock;
use std::time::Instant;

use salvo::prelude::*;
use serde::Serialize;
use uuid::Uuid;
use vms_core::action::PtzCommand;

use crate::{
    error::{parse_body, parse_id, ApiError},
    logs::{parse_level, LogLine, RECENT},
    state::AppState,
};

/// When the API started, for the uptime.
static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);

/// The most log lines one request returns.
const MAX_LOG_LINES: usize = 1000;

#[derive(Serialize)]
pub struct SystemHealthDto {
    /// `ok`, or `degraded` when the database is unreachable or the recording
    /// disk is nearly full.
    pub status: &'static str,
    pub version: &'static str,
    pub uptime_secs: u64,
    pub database: ComponentDto,
    pub storage: Option<StorageDto>,
    pub cameras: Vec<CameraHealthDto>,
}

#[derive(Serialize)]
pub struct ComponentDto {
    pub ok: bool,
    pub error: Option<String>,
}

#[derive(Serialize)]
pub struct StorageDto {
    pub recording_dir: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Serialize)]
pub struct CameraHealthDto {
    pub id: Uuid,
    pub name: String,
    pub enabled: bool,
    /// The camera's media pipeline runs.
    pub running: bool,
    pub recording: bool,
}

#[derive(Serialize)]
pub struct LogPageDto {
    /// Newest first.
    pub lines: Vec<LogLine>,
}

/// Starts the uptime clock; called when the router is built.
pub(crate) fn mark_started() {
    LazyLock::force(&STARTED);
}

/// GET /system/health
#[handler]
pub async fn health(depot: &mut Depot) -> Result<Json<SystemHealthDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let database = match state.db.ping().await {
        Ok(()) => ComponentDto {
            ok: true,
            error: None,
        },
        Err(e) => ComponentDto {
            ok: false,
            error: Some(e.to_string()),
        },
    };
    let cameras = match database.ok {
        true => state
            .camera_repo
            .list()
            .await?
            .into_iter()
            .map(|c| CameraHealthDto {
                running: state.media_manager.is_running(c.id),
                recording: state.media_manager.is_recording(c.id),
                id: c.id,
                name: c.name,
                enabled: c.enabled,
            })
            .collect(),
        false => Vec::new(),
    };
    let storage = storage(&state.media_recording_dir);
    let disk_low = storage
        .as_ref()
        .is_some_and(|s| s.total_bytes > 0 && s.available_bytes < s.total_bytes / 20);
    Ok(Json(SystemHealthDto {
        status: if database.ok && !disk_low {
            "ok"
        } else {
            "degraded"
        },
        version: env!("CARGO_PKG_VERSION"),
        uptime_secs: STARTED.elapsed().as_secs(),
        database,
        storage,
        cameras,
    }))
}

/// GET /system/logs?level=<min level>&after=<seq>&limit=<n>
///
/// The daemon's recent log lines, newest first. `level` defaults to `info`,
/// `limit` to 200 (at most 1000); `after` gives only lines newer than that
/// `seq`, for polling.
#[handler]
pub async fn logs(req: &mut Request) -> Result<Json<LogPageDto>, ApiError> {
    let level = match req.query::<String>("level") {
        None => tracing::Level::INFO,
        Some(l) => parse_level(&l).ok_or_else(|| {
            ApiError::bad_request("level: expected error, warn, info, debug or trace")
        })?,
    };
    let after = match req.query::<String>("after") {
        None => None,
        Some(a) => Some(
            a.trim()
                .parse::<u64>()
                .map_err(|_| ApiError::bad_request("after: expected a line's seq"))?,
        ),
    };
    let limit = match req.query::<String>("limit") {
        None => 200,
        Some(l) => l
            .trim()
            .parse::<usize>()
            .ok()
            .filter(|l| (1..=MAX_LOG_LINES).contains(l))
            .ok_or_else(|| {
                ApiError::bad_request(format!("limit: expected 1 to {MAX_LOG_LINES}"))
            })?,
    };
    Ok(Json(LogPageDto {
        lines: RECENT.recent(level, after, limit),
    }))
}

/// POST /cameras/{id}/ptz, with a `PtzCommand` body
///
/// The route and its permission are in place for the desktop app; moving
/// cameras over ONVIF isn't implemented yet, so a valid command answers 501.
#[handler]
pub async fn ptz(req: &mut Request, res: &mut Response) -> Result<(), ApiError> {
    parse_id(req)?;
    let _command: PtzCommand = parse_body(req).await?;
    res.status_code(StatusCode::NOT_IMPLEMENTED);
    res.render(Json(serde_json::json!({
        "error": "PTZ control is not supported yet",
        "code": "not_implemented",
    })));
    Ok(())
}

/// Space on the filesystem that holds `dir`.
fn storage(dir: &std::path::Path) -> Option<StorageDto> {
    let path = std::fs::canonicalize(dir)
        .or_else(|_| std::path::absolute(dir))
        .ok()?;
    let disks = sysinfo::Disks::new_with_refreshed_list();
    let disk = disks
        .list()
        .iter()
        .filter(|d| path.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())?;
    Some(StorageDto {
        recording_dir: dir.display().to_string(),
        total_bytes: disk.total_space(),
        available_bytes: disk.available_space(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_is_found_for_an_existing_directory() {
        let s = storage(&std::env::temp_dir()).expect("a disk for the temp dir");
        assert!(s.total_bytes >= s.available_bytes);
    }
}
