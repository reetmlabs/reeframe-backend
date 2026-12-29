//! Camera events: markers for the scrub timeline (`GET /cameras/{id}/events`),
//! the Events inbox across cameras (`GET /events`), and acknowledging them.
//! The inbox also holds the backend's system events
//! (`vms_core::system_event`), such as a camera going offline.

use chrono::{DateTime, FixedOffset};
use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::system_event::{Severity, SystemEventKind};
use vms_core::AuthClaims;
use vms_db::{Acknowledgement, EventCursor, EventFilter};

use crate::{
    error::{parse_id, ApiError},
    routes::recordings::parse_query_datetime,
    state::AppState,
};

/// The page size of `GET /events` when `limit` isn't given.
const DEFAULT_PAGE: u64 = 50;

/// The longest acknowledgement note, in characters.
const MAX_NOTE_CHARS: usize = 1000;

/// The most events one bulk acknowledgement takes.
pub const MAX_BULK: usize = 500;

// -- DTOs --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct EventDto {
    pub id: Uuid,
    /// `null` for a system event about no camera, such as `disk_low`.
    pub camera_id: Option<Uuid>,
    /// A camera event such as `motion_started`, or a system event kind.
    pub event_type: String,
    /// The system event kind; `null` for camera analytics events.
    pub kind: Option<SystemEventKind>,
    pub severity: Severity,
    /// What the event is about; `null` for none.
    pub subject: Option<SubjectDto>,
    /// A line for people; set on system events.
    pub message: Option<String>,
    pub occurred_at: DateTime<FixedOffset>,
    /// Camera events: what the detector reported. System events: the kind's
    /// fields, such as `error` for `camera_offline` and `pipeline_run_failed`,
    /// `available_bytes` and `total_bytes` for `disk_low`, `valid_until`
    /// for `license_expiring`.
    pub payload: serde_json::Value,
    /// `null` until someone acknowledges the event.
    pub acknowledgement: Option<AcknowledgementDto>,
    /// Whether `GET /events/{id}/snapshot` has a picture: one taken when
    /// the event happened, or a timeline thumbnail within 5 s of it.
    pub has_snapshot: bool,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct SubjectDto {
    /// `camera` or `pipeline`.
    #[serde(rename = "type")]
    pub kind: String,
    pub id: Uuid,
    /// Its name when the event was raised; `null` on camera analytics events.
    pub name: Option<String>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AcknowledgementDto {
    pub at: DateTime<FixedOffset>,
    pub user_id: Option<Uuid>,
    pub user_name: Option<String>,
    pub note: Option<String>,
}

impl From<vms_db::entities::event::Model> for EventDto {
    fn from(m: vms_db::entities::event::Model) -> Self {
        let acknowledgement = m.acknowledged_at.map(|at| AcknowledgementDto {
            at,
            user_id: m.acknowledged_by,
            user_name: m.acknowledged_by_name,
            note: m.acknowledge_note,
        });
        let subject = match (m.subject_type, m.subject_id) {
            (Some(kind), Some(id)) => Some(SubjectDto {
                kind,
                id,
                name: m.subject_name,
            }),
            _ => m.camera_id.map(|id| SubjectDto {
                kind: "camera".into(),
                id,
                name: None,
            }),
        };
        Self {
            id: m.id,
            camera_id: m.camera_id,
            kind: SystemEventKind::parse(&m.event_type),
            severity: Severity::parse(&m.severity).unwrap_or_default(),
            subject,
            message: m.message,
            event_type: m.event_type,
            occurred_at: m.occurred_at,
            payload: m.payload,
            acknowledgement,
            has_snapshot: false,
        }
    }
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct EventPageDto {
    /// Newest first.
    pub events: Vec<EventDto>,
    /// Pass as `cursor` for the next page; `null` on the last page.
    pub next_cursor: Option<String>,
}

#[derive(Deserialize, Default, salvo::oapi::ToSchema)]
pub struct AcknowledgeBody {
    pub note: Option<String>,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct AcknowledgeManyBody {
    pub event_ids: Vec<Uuid>,
    pub note: Option<String>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AcknowledgeManyDto {
    /// The events that exist, acknowledged now or before.
    pub acknowledged: Vec<Uuid>,
    /// Ids with no event.
    pub not_found: Vec<Uuid>,
}

// -- Handlers --

/// GET /cameras/{id}/events?from=<rfc3339>&to=<rfc3339>&type=<event_type>&acknowledged=<bool>
///
/// Markers for the scrub timeline, oldest first. `type` is optional and repeatable.
#[endpoint(parameters(
    ("from" = String, Query, description = "Events at or after this time (RFC 3339)."),
    ("to" = String, Query, description = "Events before this time (RFC 3339)."),
    ("type" = Option<String>, Query, description = "One event type, or several, repeated or separated by commas."),
    ("acknowledged" = Option<bool>, Query, description = "false for only unacknowledged events, true for only acknowledged ones."),
))]
pub async fn list_camera_events(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<EventDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let camera_id = parse_id(req)?;
    let from = parse_query_datetime(req, "from")?;
    let to = parse_query_datetime(req, "to")?;

    if from >= to {
        return Err(ApiError::bad_request("'from' must be earlier than 'to'"));
    }

    let event_types = list_query(req, "type");
    let acknowledged = acknowledged_query(req)?;
    let events = state
        .events_repo
        .list_for_camera(
            camera_id,
            from.fixed_offset(),
            to.fixed_offset(),
            &event_types,
            acknowledged,
        )
        .await?;

    Ok(Json(with_snapshots(
        state,
        events.into_iter().map(EventDto::from).collect(),
    )))
}

/// GET /events
///
/// The Events inbox across cameras, newest first. See [`filter_from`].
#[endpoint(parameters(
    ("camera_id" = Option<String>, Query, description = "One camera id, or several, repeated or separated by commas."),
    ("type" = Option<String>, Query, description = "One event type, or several, repeated or separated by commas; system event kinds included."),
    ("severity" = Option<String>, Query, description = "info, warning or error; several repeated or separated by commas."),
    ("from" = Option<String>, Query, description = "Events at or after this time (RFC 3339)."),
    ("to" = Option<String>, Query, description = "Events before this time (RFC 3339)."),
    ("acknowledged" = Option<bool>, Query, description = "false for only unacknowledged events, true for only acknowledged ones."),
    ("cursor" = Option<String>, Query, description = "The next_cursor of the previous page."),
    ("limit" = Option<u32>, Query, description = "Page size, 1 to 200 (default 50)."),
))]
pub async fn list_events(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<EventPageDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let filter = filter_from(req)?;
    let page = state.events_repo.list(&filter).await?;
    Ok(Json(EventPageDto {
        events: with_snapshots(state, page.events.into_iter().map(EventDto::from).collect()),
        next_cursor: page.next_cursor.map(|c| c.encode()),
    }))
}

/// POST /events/{id}/acknowledge, with an optional `{"note"}`
///
/// An event keeps its first acknowledgement; acknowledging it again
/// returns it unchanged.
#[endpoint(request_body = Option<AcknowledgeBody>)]
pub async fn acknowledge_event(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<EventDto>, ApiError> {
    let id = parse_id(req)?;
    let body: AcknowledgeBody = optional_body(req).await?;
    let ack = acknowledgement(depot, body.note)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    if state.events_repo.acknowledge(&[id], &ack).await?.is_empty() {
        return Err(ApiError::not_found("event not found"));
    }
    let event = state
        .events_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found("event not found"))?;
    let mut dto = with_snapshots(state, vec![event.into()]);
    Ok(Json(dto.remove(0)))
}

/// GET /events/{id}/snapshot
///
/// A JPEG of the event: the picture taken when it happened, or else the
/// timeline thumbnail nearest to it within 5 s; `404` without either.
#[endpoint]
pub async fn get_event_snapshot(
    req: &mut Request,
    depot: &mut Depot,
    res: &mut Response,
) -> Result<(), ApiError> {
    use vms_media::event_snapshot;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let event = state
        .events_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found("event not found"))?;
    let camera_id = event
        .camera_id
        .ok_or_else(|| ApiError::not_found("the event has no camera"))?;
    let dir = &state.media_recording_dir;
    let own = event_snapshot::path(dir, camera_id, id);
    let (path, max_age) = if own.is_file() {
        // The event's own picture never changes.
        (own, "private, max-age=31536000, immutable")
    } else {
        let near =
            event_snapshot::thumbnail_near(dir, camera_id, event.occurred_at.timestamp_millis())
                .ok_or_else(|| ApiError::not_found("no picture for this event"))?;
        // The event's own picture may still be on its way.
        (near, "private, max-age=60")
    };
    let file = salvo::fs::NamedFile::open(&path)
        .await
        .map_err(|_| ApiError::not_found("no picture for this event"))?;
    file.send(req.headers(), res).await;
    let _ = res.add_header("cache-control", max_age, true);
    Ok(())
}

/// Sets `has_snapshot` on events of cameras, reading each camera's
/// thumbnail folder once.
fn with_snapshots(state: &AppState, mut events: Vec<EventDto>) -> Vec<EventDto> {
    use std::collections::HashMap;
    use vms_media::event_snapshot::{path, THUMBNAIL_WINDOW_MS};
    let dir = &state.media_recording_dir;
    let mut thumbs: HashMap<Uuid, Vec<i64>> = HashMap::new();
    for e in &mut events {
        let Some(cam) = e.camera_id else { continue };
        if path(dir, cam, e.id).is_file() {
            e.has_snapshot = true;
            continue;
        }
        let at = e.occurred_at.timestamp_millis();
        let list = thumbs
            .entry(cam)
            .or_insert_with(|| thumbnail_times(dir, cam));
        e.has_snapshot = list.iter().any(|ms| (ms - at).abs() <= THUMBNAIL_WINDOW_MS);
    }
    events
}

/// The times of a camera's timeline thumbnails, from their `<ms>.jpg` names.
fn thumbnail_times(recording_dir: &std::path::Path, camera_id: Uuid) -> Vec<i64> {
    let dir = recording_dir
        .join("thumbnails")
        .join(format!("cam_{}", camera_id.as_simple()));
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|e| {
                    e.ok()?
                        .file_name()
                        .to_str()?
                        .strip_suffix(".jpg")?
                        .parse()
                        .ok()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// POST /events/acknowledge, with `{"event_ids": [...], "note"?}`
#[endpoint(request_body = AcknowledgeManyBody)]
pub async fn acknowledge_events(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<AcknowledgeManyDto>, ApiError> {
    let body: AcknowledgeManyBody = req
        .parse_json()
        .await
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    if body.event_ids.is_empty() || body.event_ids.len() > MAX_BULK {
        return Err(ApiError::bad_request(format!(
            "event_ids: expected 1 to {MAX_BULK} ids"
        )));
    }
    let ack = acknowledgement(depot, body.note)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let acknowledged = state.events_repo.acknowledge(&body.event_ids, &ack).await?;
    let not_found = body
        .event_ids
        .iter()
        .filter(|id| !acknowledged.contains(id))
        .copied()
        .collect();
    Ok(Json(AcknowledgeManyDto {
        acknowledged,
        not_found,
    }))
}

// -- Helpers --

/// The caller's acknowledgement with a checked `note`.
fn acknowledgement(depot: &Depot, note: Option<String>) -> Result<Acknowledgement, ApiError> {
    let claims = depot
        .obtain::<AuthClaims>()
        .map_err(|_| ApiError::forbidden("not signed in"))?;
    let note = note.map(|n| n.trim().to_owned()).filter(|n| !n.is_empty());
    if note
        .as_ref()
        .is_some_and(|n| n.chars().count() > MAX_NOTE_CHARS)
    {
        return Err(ApiError::bad_request(format!(
            "note: at most {MAX_NOTE_CHARS} characters"
        )));
    }
    Ok(Acknowledgement {
        user_id: claims.user_id,
        user_name: claims.username.clone(),
        note,
    })
}

/// A JSON body that may be left out.
async fn optional_body<T: serde::de::DeserializeOwned + Default>(
    req: &mut Request,
) -> Result<T, ApiError> {
    let bytes = req
        .payload()
        .await
        .map_err(|e| ApiError::bad_request(e.to_string()))?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes).map_err(|e| ApiError::bad_request(e.to_string()))
}

/// A query parameter given repeatedly or as a comma list.
pub(crate) fn list_query(req: &Request, name: &str) -> Vec<String> {
    req.queries()
        .get_vec(name)
        .map(|v| {
            v.iter()
                .flat_map(|s| s.split(','))
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn acknowledged_query(req: &Request) -> Result<Option<bool>, ApiError> {
    match req
        .query::<String>("acknowledged")
        .as_deref()
        .map(str::trim)
    {
        None | Some("") => Ok(None),
        Some("true") => Ok(Some(true)),
        Some("false") => Ok(Some(false)),
        Some(_) => Err(ApiError::bad_request(
            "acknowledged: expected true or false",
        )),
    }
}

/// The inbox filter: `camera_id`, `type` and `severity` (repeated or comma lists),
/// `from`/`to` (RFC 3339), `acknowledged`, `cursor` and `limit` (1 to 200).
fn filter_from(req: &Request) -> Result<EventFilter, ApiError> {
    let time = |name: &str| -> Result<_, ApiError> {
        req.query::<String>(name)
            .filter(|v| !v.trim().is_empty())
            .map(|v| {
                DateTime::parse_from_rfc3339(v.trim()).map_err(|_| {
                    ApiError::bad_request(format!("{name}: expected an RFC 3339 time"))
                })
            })
            .transpose()
    };
    let camera_ids = list_query(req, "camera_id")
        .iter()
        .map(|s| {
            s.parse::<Uuid>()
                .map_err(|_| ApiError::bad_request("camera_id: expected UUIDs"))
        })
        .collect::<Result<_, _>>()?;
    let severities = list_query(req, "severity");
    if let Some(bad) = severities.iter().find(|s| Severity::parse(s).is_none()) {
        return Err(ApiError::bad_request(format!(
            "severity: expected info, warning or error, not {bad:?}"
        )));
    }
    let before = req
        .query::<String>("cursor")
        .filter(|c| !c.trim().is_empty())
        .map(|c| {
            EventCursor::decode(c.trim())
                .ok_or_else(|| ApiError::bad_request("cursor: not a cursor from this API"))
        })
        .transpose()?;
    let limit = match req.query::<String>("limit") {
        None => DEFAULT_PAGE,
        Some(l) => l
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|l| (1..=vms_db::repos::event::MAX_EVENT_PAGE).contains(l))
            .ok_or_else(|| {
                ApiError::bad_request(format!(
                    "limit: expected 1 to {}",
                    vms_db::repos::event::MAX_EVENT_PAGE
                ))
            })?,
    };
    Ok(EventFilter {
        camera_ids,
        event_types: list_query(req, "type"),
        severities,
        from: time("from")?,
        to: time("to")?,
        acknowledged: acknowledged_query(req)?,
        before,
        limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(query: &str) -> Request {
        let mut req = Request::default();
        *req.uri_mut() = format!("http://localhost/events?{query}").parse().unwrap();
        req
    }

    #[test]
    fn the_query_string_becomes_an_inbox_filter() {
        let cam = Uuid::new_v4();
        let cursor = EventCursor {
            occurred_at: chrono::Utc::now().fixed_offset(),
            id: Uuid::new_v4(),
        };
        let f = filter_from(&request(&format!(
            "camera_id={cam}&type=motion_started,tamper_detected&acknowledged=false\
             &severity=warning,error&from=2026-12-01T00:00:00Z&cursor={}&limit=10",
            cursor.encode()
        )))
        .unwrap();
        assert_eq!(f.camera_ids, [cam]);
        assert_eq!(f.event_types, ["motion_started", "tamper_detected"]);
        assert_eq!(f.severities, ["warning", "error"]);
        assert_eq!(f.acknowledged, Some(false));
        assert_eq!(f.before, Some(cursor));
        assert_eq!(f.limit, 10);
        assert!(f.from.is_some() && f.to.is_none());
        assert_eq!(filter_from(&request("")).unwrap().limit, DEFAULT_PAGE);
    }

    #[test]
    fn bad_inbox_queries_answer_400() {
        for q in [
            "camera_id=nope",
            "acknowledged=maybe",
            "cursor=abc",
            "limit=0",
            "limit=201",
            "to=yesterday",
            "severity=urgent",
        ] {
            let e = filter_from(&request(q)).unwrap_err();
            assert_eq!(e.status, StatusCode::BAD_REQUEST, "{q}");
        }
    }
}
