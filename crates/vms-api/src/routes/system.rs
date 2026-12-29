//! System health and the daemon's recent log (`health.read`: Admin, Auditor,
//! Operator), the license (any signed-in user), and PTZ control
//! (`ptz.control`: Admin, Operator).

use std::sync::{LazyLock, Mutex};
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

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct SystemHealthDto {
    /// `ok`, or `degraded` when the database is unreachable or the recording
    /// disk has less free space than `events.disk_low_percent`.
    pub status: &'static str,
    pub version: &'static str,
    pub uptime_secs: u64,
    pub database: ComponentDto,
    pub storage: Option<StorageDto>,
    /// The backend process; `null` when the platform can't tell.
    pub process: Option<ProcessDto>,
    pub memory: MemoryDto,
    /// The host's time zone as an IANA name, such as `Europe/Berlin`; `UTC`
    /// when none is configured. Recordings use `recordings.timezone`.
    pub timezone: String,
    pub cameras: Vec<CameraHealthDto>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct ProcessDto {
    /// CPU use since the previous health request, as a share of the whole
    /// host (all cores), 0 to 100.
    pub cpu_percent: f64,
    /// Resident memory.
    pub rss_bytes: u64,
}

/// The host's memory.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct MemoryDto {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct ComponentDto {
    pub ok: bool,
    pub error: Option<String>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct StorageDto {
    pub recording_dir: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct CameraHealthDto {
    pub id: Uuid,
    pub name: String,
    pub enabled: bool,
    /// The camera's main stream is open.
    pub running: bool,
    pub recording: bool,
    /// The last reason its stream failed, kept after it recovers; `null` if
    /// it hasn't failed since the backend started.
    pub last_error: Option<String>,
    pub last_error_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Measured frames per second of the main stream; `null` when no video
    /// flows or nothing holds the stream (live view alone doesn't).
    pub fps: Option<f64>,
    /// Measured video bitrate of the main stream, like `fps`.
    pub bitrate_kbps: Option<f64>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct LogPageDto {
    /// Newest first.
    pub lines: Vec<LogLine>,
}

/// Starts the uptime clock; called when the router is built.
pub(crate) fn mark_started() {
    LazyLock::force(&STARTED);
}

/// GET /system/health
#[endpoint]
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
            .map(|c| {
                let status = state.media_manager.camera_status(c.id);
                CameraHealthDto {
                    running: state.media_manager.is_running(c.id),
                    recording: state.media_manager.is_recording(c.id),
                    id: c.id,
                    name: c.name,
                    enabled: c.enabled,
                    last_error: status.last_error,
                    last_error_at: status.last_error_at,
                    fps: status.fps,
                    bitrate_kbps: status.bitrate_kbps,
                }
            })
            .collect(),
        false => Vec::new(),
    };
    let dir = state.media_recording_dir.clone();
    let (storage, (process, memory)) =
        tokio::task::spawn_blocking(move || (storage(&dir), resources()))
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?;
    let disk_low = storage.as_ref().is_some_and(|s| {
        s.total_bytes > 0
            && (s.available_bytes as f64 * 100.0 / s.total_bytes as f64) < state.disk_low_percent
    });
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
        process,
        memory,
        timezone: host_timezone(),
        cameras,
    }))
}

/// The host's time zone from `TZ`, then the `/etc/localtime` link, then
/// `/etc/timezone`.
fn host_timezone() -> String {
    resolve_timezone(
        std::env::var("TZ").ok().as_deref(),
        std::fs::read_link("/etc/localtime").ok().as_deref(),
        std::fs::read_to_string("/etc/timezone").ok().as_deref(),
    )
}

/// The first source that names a known IANA zone, or `UTC`.
fn resolve_timezone(
    tz_env: Option<&str>,
    localtime_link: Option<&std::path::Path>,
    etc_timezone: Option<&str>,
) -> String {
    // `TZ` may be `Europe/Berlin`, `:Europe/Berlin` or a path into zoneinfo.
    let from_env = tz_env.map(|tz| zone_from_path(tz.trim().trim_start_matches(':')));
    let from_link = localtime_link.and_then(|p| p.to_str()).map(zone_from_path);
    let from_file = etc_timezone.and_then(|s| s.lines().next()).map(str::trim);
    [from_env, from_link, from_file]
        .into_iter()
        .flatten()
        .find(|name| jiff::tz::TimeZone::get(name).is_ok())
        .filter(|name| !UTC_ALIASES.contains(name))
        .map_or_else(|| "UTC".to_owned(), str::to_owned)
}

/// IANA names of UTC itself, reported as `UTC`.
const UTC_ALIASES: [&str; 7] = [
    "Etc/UTC",
    "Etc/UCT",
    "Etc/Universal",
    "Etc/Zulu",
    "UCT",
    "Universal",
    "Zulu",
];

/// `Europe/Berlin` out of `/usr/share/zoneinfo/Europe/Berlin` (also the
/// `posix/` and `right/` trees); anything else unchanged.
fn zone_from_path(path: &str) -> &str {
    let zone = path.rsplit_once("zoneinfo/").map_or(path, |(_, zone)| zone);
    zone.strip_prefix("posix/")
        .or_else(|| zone.strip_prefix("right/"))
        .unwrap_or(zone)
}

/// GET /system/logs?level=<min level>&after=<seq>&limit=<n>
///
/// The daemon's recent log lines, newest first. `level` defaults to `info`,
/// `limit` to 200 (at most 1000); `after` gives only lines newer than that
/// `seq`, for polling.
#[endpoint(parameters(
    ("level" = Option<String>, Query, description = "The least severe level: error, warn, info (default), debug or trace."),
    ("after" = Option<u64>, Query, description = "Only lines with a greater seq, for polling."),
    ("limit" = Option<u32>, Query, description = "Most lines, 1 to 1000 (default 200)."),
))]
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

/// GET /system/license
///
/// The edition (`community` or `pro`), when the license ends (`null` on
/// Community or for one that doesn't end), and the Pro features it unlocks.
#[endpoint]
pub async fn license(depot: &mut Depot) -> Json<vms_core::license::LicenseInfo> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Json(state.license.info())
}

/// POST /cameras/{id}/ptz, with a `PtzCommand` body
///
/// The route and its permission are in place for the desktop app; moving
/// cameras over ONVIF isn't implemented yet, so a valid command answers 501.
#[endpoint(
    request_body = PtzCommand,
    status_codes(400, 401, 403, 404, 500, 501),
    responses((status_code = 501, description = "PTZ control isn't implemented yet"))
)]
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

/// Kept between requests: CPU use is measured from one refresh to the next.
static SYSTEM: LazyLock<Mutex<(sysinfo::System, bool)>> =
    LazyLock::new(|| Mutex::new((sysinfo::System::new(), false)));

/// The process's CPU and memory, and the host's memory.
fn resources() -> (Option<ProcessDto>, MemoryDto) {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate};
    let mut guard = SYSTEM.lock().unwrap_or_else(|e| e.into_inner());
    let (sys, measured) = &mut *guard;
    let pid = sysinfo::get_current_pid().ok();
    let refresh = |sys: &mut sysinfo::System| {
        if let Some(pid) = pid {
            sys.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                false,
                ProcessRefreshKind::nothing().with_cpu().with_memory(),
            );
        }
    };
    refresh(sys);
    if !*measured {
        // The first CPU reading needs a second refresh a moment later.
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        refresh(sys);
        *measured = true;
    }
    sys.refresh_memory();
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    let process = pid.and_then(|pid| sys.process(pid)).map(|p| ProcessDto {
        cpu_percent: ((f64::from(p.cpu_usage()) / cores) * 10.0).round() / 10.0,
        rss_bytes: p.memory(),
    });
    let memory = MemoryDto {
        total_bytes: sys.total_memory(),
        available_bytes: sys.available_memory(),
    };
    (process, memory)
}

/// Space on the filesystem that holds `dir`.
fn storage(dir: &std::path::Path) -> Option<StorageDto> {
    let (total_bytes, available_bytes) = vms_engine::system_events::disk_space(dir)?;
    Some(StorageDto {
        recording_dir: dir.display().to_string(),
        total_bytes,
        available_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn timezone_comes_from_tz_then_localtime_then_etc_timezone() {
        let link = Path::new("../usr/share/zoneinfo/America/New_York");
        assert_eq!(
            resolve_timezone(Some("Europe/Berlin"), Some(link), Some("Asia/Tokyo\n")),
            "Europe/Berlin"
        );
        assert_eq!(
            resolve_timezone(Some(":/usr/share/zoneinfo/Europe/Paris"), None, None),
            "Europe/Paris"
        );
        // A POSIX rule or an unknown name is skipped.
        assert_eq!(
            resolve_timezone(Some("CET-1CEST"), Some(link), None),
            "America/New_York"
        );
        assert_eq!(
            resolve_timezone(
                None,
                Some(Path::new("/usr/share/zoneinfo/posix/Asia/Tehran")),
                None
            ),
            "Asia/Tehran"
        );
        assert_eq!(
            resolve_timezone(None, Some(Path::new("/etc/foo")), Some("Asia/Tokyo\n")),
            "Asia/Tokyo"
        );
        assert_eq!(resolve_timezone(None, None, Some("nowhere\n")), "UTC");
        assert_eq!(resolve_timezone(None, None, None), "UTC");
        for alias in UTC_ALIASES {
            assert_eq!(resolve_timezone(Some(alias), None, None), "UTC", "{alias}");
        }
        assert_eq!(
            resolve_timezone(None, Some(Path::new("/usr/share/zoneinfo/Etc/UTC")), None),
            "UTC"
        );
    }

    #[test]
    fn host_timezone_is_a_known_zone() {
        assert!(jiff::tz::TimeZone::get(&host_timezone()).is_ok());
    }

    #[test]
    fn storage_is_found_for_an_existing_directory() {
        let s = storage(&std::env::temp_dir()).expect("a disk for the temp dir");
        assert!(s.total_bytes >= s.available_bytes);
    }

    #[test]
    fn the_process_and_host_memory_are_measured() {
        let (process, memory) = resources();
        let process = process.expect("this process");
        assert!(process.rss_bytes > 0);
        assert!((0.0..=100.0).contains(&process.cpu_percent));
        assert!(memory.total_bytes >= memory.available_bytes && memory.total_bytes > 0);
        // The second reading measures from the first.
        assert!(resources().0.is_some());
    }
}
