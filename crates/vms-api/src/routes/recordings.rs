use std::path::Path;

use chrono::{DateTime, FixedOffset, Utc};
use salvo::fs::NamedFile;
use salvo::prelude::*;
use serde::Serialize;
use uuid::Uuid;
use vms_engine::coverage::merge_intervals;
use vms_media::resolve_recording_file;

use crate::{
    error::{parse_id, ApiError},
    state::AppState,
};

// -- Response DTOs --

/// A recording chunk as returned by the API. The on-disk `file_path` is not
/// exposed; callers fetch the bytes through `GET /recordings/{id}/stream`.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct RecordingDto {
    pub id: Uuid,
    pub chunk_index: i32,
    pub start_time: DateTime<FixedOffset>,
    pub end_time: Option<DateTime<FixedOffset>>,
    pub size_bytes: Option<i64>,
    pub codec: Option<String>,
}

impl From<vms_db::entities::recording::Model> for RecordingDto {
    fn from(m: vms_db::entities::recording::Model) -> Self {
        Self {
            id: m.id,
            chunk_index: m.chunk_index,
            start_time: m.start_time,
            end_time: m.end_time,
            size_bytes: m.size_bytes,
            codec: m.codec,
        }
    }
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct PlaybackDto {
    pub recording_id: Uuid,
    pub stream_url: String,
    pub offset_secs: f64,
}

/// One precomputed daily-coverage row. See `vms_engine::coverage` for how
/// `session_ranges`/`coverage_seconds` are derived (a port of the frontend's
/// `RecordingModel::dailySummaries()` merge algorithm).
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct DailyCoverageDto {
    pub camera_id: Uuid,
    pub date: chrono::NaiveDate,
    pub coverage_seconds: i64,
    pub session_ranges: serde_json::Value,
    pub chunk_count: i32,
    pub total_size_bytes: Option<i64>,
    pub is_finalized: bool,
    pub purged_by_retention: bool,
}

impl From<vms_db::entities::daily_recording_coverage::Model> for DailyCoverageDto {
    fn from(m: vms_db::entities::daily_recording_coverage::Model) -> Self {
        Self {
            camera_id: m.camera_id,
            date: m.day,
            coverage_seconds: m.coverage_seconds,
            session_ranges: m.session_ranges,
            chunk_count: m.chunk_count,
            total_size_bytes: m.total_size_bytes,
            is_finalized: m.is_finalized,
            purged_by_retention: m.purged_by_retention,
        }
    }
}

// -- Internal helpers --

/// Parse a bare calendar date out of a query parameter, e.g. `?from=2026-07-01`.
fn parse_query_date(req: &mut Request, name: &str) -> Result<chrono::NaiveDate, ApiError> {
    let raw = req
        .query::<String>(name)
        .ok_or_else(|| ApiError::bad_request(format!("missing '{name}' query parameter")))?;
    chrono::NaiveDate::parse_from_str(&raw, "%Y-%m-%d")
        .map_err(|_| ApiError::bad_request(format!("invalid '{name}', expected yyyy-mm-dd")))
}

/// Parse an RFC 3339 datetime out of a query parameter, e.g.
/// `?from=2026-07-01T14:00:00Z`.
pub(crate) fn parse_query_datetime(
    req: &mut Request,
    name: &str,
) -> Result<DateTime<Utc>, ApiError> {
    let raw = req
        .query::<String>(name)
        .ok_or_else(|| ApiError::bad_request(format!("missing '{name}' query parameter")))?;
    DateTime::parse_from_rfc3339(&raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|_| {
            ApiError::bad_request(format!(
                "invalid '{name}', expected RFC 3339, e.g. 2026-07-01T14:00:00Z"
            ))
        })
}

/// An open row (`end_time IS NULL`) is only being written if its camera is
/// recording. Otherwise it is an interrupted chunk that was never finalized,
/// and serving it would return a file that fails to play.
fn is_untrustworthy_open_chunk(
    end_time: Option<DateTime<FixedOffset>>,
    camera_is_recording: bool,
) -> bool {
    end_time.is_none() && !camera_is_recording
}

// -- Handlers --

/// GET /cameras/{id}/recordings?from=<rfc3339>&to=<rfc3339>
///
/// Chunks overlapping `[from, to)`, oldest first.
#[endpoint(parameters(
    ("from" = String, Query, description = "Start of the range (RFC 3339)."),
    ("to" = String, Query, description = "End of the range (RFC 3339)."),
))]
pub async fn list_recordings(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<RecordingDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let camera_id = parse_id(req)?;
    let from = parse_query_datetime(req, "from")?;
    let to = parse_query_datetime(req, "to")?;

    if from >= to {
        return Err(ApiError::bad_request("'from' must be earlier than 'to'"));
    }

    let recordings = state
        .recording_repo
        .list_for_camera(camera_id, from.fixed_offset(), to.fixed_offset())
        .await?;

    Ok(Json(
        recordings.into_iter().map(RecordingDto::from).collect(),
    ))
}

/// GET /cameras/{id}/playback?at=<rfc3339>
///
/// Resolves an instant to the chunk covering it and the offset into that
/// chunk, for starting playback at a point in the past. `stream_url` is a
/// Range-enabled MP4 (`GET /recordings/{id}/stream`); the caller loads it and
/// seeks to `offset_secs`. No transcoding is needed because chunks are
/// written with `moov` before `mdat`.
///
/// If `at` falls in a gap (camera offline, outside recorded history, or only
/// an open chunk from a camera that isn't recording), responds `404` with the
/// nearest chunk boundaries on either side so the caller can jump to the
/// nearest available footage.
#[endpoint(parameters(
    ("at" = String, Query, description = "The instant to play from (RFC 3339)."),
))]
pub async fn get_playback(
    req: &mut Request,
    depot: &mut Depot,
    res: &mut Response,
) -> Result<(), ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let camera_id = parse_id(req)?;
    let at = parse_query_datetime(req, "at")?;
    let at_offset = at.fixed_offset();

    if let Some(rec) = state
        .recording_repo
        .resolve_at(camera_id, at_offset)
        .await?
    {
        let untrustworthy =
            is_untrustworthy_open_chunk(rec.end_time, state.media_manager.is_recording(camera_id));

        if !untrustworthy {
            let offset_secs = (at_offset - rec.start_time).num_milliseconds() as f64 / 1000.0;
            res.render(Json(PlaybackDto {
                recording_id: rec.id,
                stream_url: format!("/recordings/{}/stream", rec.id),
                offset_secs,
            }));
            return Ok(());
        }
    }

    let (before, after) = state
        .recording_repo
        .nearest_boundaries(camera_id, at_offset)
        .await?;

    res.status_code(StatusCode::NOT_FOUND);
    res.render(Json(serde_json::json!({
        "error": "no recording covers this time",
        "nearest_before": before.map(|r| r.end_time),
        "nearest_after": after.map(|r| r.start_time),
    })));
    Ok(())
}

/// GET /recordings/{id}/stream
///
/// Serves the chunk's MP4 file off disk with `Accept-Ranges: bytes` support
/// (`salvo::fs::NamedFile` handles Range parsing, `206 Partial Content`,
/// ETag/If-None-Match, etc.). A `<video>` element can seek without
/// server-side work because chunks are written with `moov` before `mdat`.
#[endpoint]
pub async fn stream_recording(
    req: &mut Request,
    depot: &mut Depot,
    res: &mut Response,
) -> Result<(), ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let rec = state.recording_repo.get(id).await?;

    let not_found = || ApiError::not_found(format!("recording {id} has no file on disk"));
    let path = match resolve_recording_file(&state.media_recording_dir, Path::new(&rec.file_path)) {
        Ok(Some(path)) => path,
        Ok(None) => {
            tracing::warn!(recording_id = %id, file_path = %rec.file_path, "Refusing to serve a recording outside the recording dir");
            return Err(not_found());
        }
        Err(e) => {
            tracing::error!(recording_id = %id, file_path = %rec.file_path, error = %e, "Recording file missing on disk");
            return Err(not_found());
        }
    };

    let file = NamedFile::open(&path).await.map_err(|e| {
        tracing::error!(recording_id = %id, file_path = %rec.file_path, error = %e, "Recording file missing on disk");
        not_found()
    })?;

    file.send(req.headers(), res).await;
    Ok(())
}

/// GET /cameras/{id}/recordings/daily-summary?from=<yyyy-mm-dd>&to=<yyyy-mm-dd>
///
/// Precomputed per-day coverage for one camera, `date` in `[from, to)`. Costs
/// `O(days)` instead of `O(chunks)`, so a recordings panel should use it for a
/// visible range instead of bucketing `GET /cameras/{id}/recordings` itself.
#[endpoint(parameters(
    ("from" = String, Query, description = "First day, yyyy-mm-dd."),
    ("to" = String, Query, description = "Day after the last, yyyy-mm-dd."),
))]
pub async fn list_daily_summary(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<DailyCoverageDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let camera_id = parse_id(req)?;
    let from = parse_query_date(req, "from")?;
    let to = parse_query_date(req, "to")?;

    if from >= to {
        return Err(ApiError::bad_request("'from' must be earlier than 'to'"));
    }

    let rows = state
        .daily_coverage_repo
        .list_range(camera_id, from, to)
        .await?;

    Ok(Json(rows.into_iter().map(DailyCoverageDto::from).collect()))
}

/// GET /recordings/daily-summary?camera_ids=<uuid,uuid,...>&from=&to=
///
/// Same as [`list_daily_summary`] for multiple cameras in one query, for fleet
/// overviews that would otherwise need one request per camera.
#[endpoint(parameters(
    ("camera_ids" = String, Query, description = "Camera ids separated by commas."),
    ("from" = String, Query, description = "First day, yyyy-mm-dd."),
    ("to" = String, Query, description = "Day after the last, yyyy-mm-dd."),
))]
pub async fn list_daily_summary_bulk(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<DailyCoverageDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let from = parse_query_date(req, "from")?;
    let to = parse_query_date(req, "to")?;

    if from >= to {
        return Err(ApiError::bad_request("'from' must be earlier than 'to'"));
    }

    let raw_ids = req
        .query::<String>("camera_ids")
        .ok_or_else(|| ApiError::bad_request("missing 'camera_ids' query parameter"))?;
    let camera_ids: Vec<Uuid> = raw_ids
        .split(',')
        .map(|s| s.trim().parse::<Uuid>())
        .collect::<Result<_, _>>()
        .map_err(|_| {
            ApiError::bad_request("invalid 'camera_ids', expected comma-separated UUIDs")
        })?;

    let rows = state
        .daily_coverage_repo
        .list_range_bulk(&camera_ids, from, to)
        .await?;

    Ok(Json(rows.into_iter().map(DailyCoverageDto::from).collect()))
}

/// The longest window `GET /recordings/coverage` answers; use the daily
/// summary for longer ranges.
const MAX_COVERAGE_WINDOW: chrono::Duration = chrono::Duration::days(7);

/// One merged stretch of recording within the requested window.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct RecordedIntervalDto {
    pub start: DateTime<FixedOffset>,
    pub end: DateTime<FixedOffset>,
    /// The camera is still recording into it; `end` is the time of the reply.
    pub open: bool,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct CameraCoverageDto {
    pub camera_id: Uuid,
    /// Whether the camera is recording now.
    pub recording: bool,
    /// Oldest first; gaps of up to 1 second are joined, so an outage of a few
    /// seconds shows.
    pub intervals: Vec<RecordedIntervalDto>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct RecordingCoverageDto {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// One entry per requested camera, in the order asked for.
    pub cameras: Vec<CameraCoverageDto>,
}

/// GET /recordings/coverage?camera_id=<uuid,uuid,...>&from=<rfc3339>&to=<rfc3339>
///
/// Merged recording intervals of several cameras in one request, for a
/// timeline. Without `camera_id` it covers every camera. Reads only chunk
/// start and end times through an index, so polling it is cheap; the window
/// is at most 7 days.
#[endpoint(parameters(
    ("camera_id" = Option<String>, Query, description = "Camera ids, repeated or separated by commas; all cameras when left out."),
    ("from" = String, Query, description = "Start of the window (RFC 3339)."),
    ("to" = String, Query, description = "End of the window (RFC 3339)."),
))]
pub async fn list_recording_coverage(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<RecordingCoverageDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let from = parse_query_datetime(req, "from")?;
    let to = parse_query_datetime(req, "to")?;
    if from >= to {
        return Err(ApiError::bad_request("'from' must be earlier than 'to'"));
    }
    if to - from > MAX_COVERAGE_WINDOW {
        return Err(ApiError::bad_request(
            "the window is at most 7 days; use /recordings/daily-summary for longer",
        ));
    }

    let requested = super::events::list_query(req, "camera_id");
    let camera_ids: Vec<Uuid> = if requested.is_empty() {
        state
            .camera_repo
            .list()
            .await?
            .into_iter()
            .map(|c| c.id)
            .collect()
    } else {
        let mut ids = Vec::with_capacity(requested.len());
        for raw in &requested {
            let id = raw
                .parse::<Uuid>()
                .map_err(|_| ApiError::bad_request("camera_id: expected UUIDs"))?;
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
        ids
    };

    let spans = state
        .recording_repo
        .spans_for_cameras(&camera_ids, from.fixed_offset(), to.fixed_offset())
        .await?;
    let mut by_camera: std::collections::HashMap<Uuid, Vec<_>> = std::collections::HashMap::new();
    for (camera_id, start, end) in spans {
        by_camera.entry(camera_id).or_default().push((start, end));
    }
    let now = Utc::now().fixed_offset();
    let cameras = camera_ids
        .into_iter()
        .map(|camera_id| {
            let recording = state.media_manager.is_recording(camera_id);
            let mine = by_camera.remove(&camera_id).unwrap_or_default();
            let intervals =
                merge_intervals(mine, from.fixed_offset(), to.fixed_offset(), now, recording)
                    .into_iter()
                    .map(|i| RecordedIntervalDto {
                        start: i.start,
                        end: i.end,
                        open: i.open,
                    })
                    .collect();
            CameraCoverageDto {
                camera_id,
                recording,
                intervals,
            }
        })
        .collect();

    Ok(Json(RecordingCoverageDto { from, to, cameras }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_chunk_is_untrustworthy_unless_camera_is_recording() {
        assert!(is_untrustworthy_open_chunk(None, false));
        assert!(!is_untrustworthy_open_chunk(None, true));
    }

    #[test]
    fn closed_chunk_is_always_trustworthy() {
        let end_time = Some(Utc::now().fixed_offset());
        assert!(!is_untrustworthy_open_chunk(end_time, false));
        assert!(!is_untrustworthy_open_chunk(end_time, true));
    }
}
