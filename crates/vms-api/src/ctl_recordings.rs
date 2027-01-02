//! `recordings.days` on a live session's `ctl` DataChannel: the days a camera
//! has recordings on and its earliest recording, for a playback calendar.
//! See `routes/ctl_cameras.md`.

use std::sync::Arc;

use chrono::{Duration, NaiveDate};
use serde_json::{json, Value};
use uuid::Uuid;
use vms_core::rbac::{roles_can, Permission};
use vms_core::VmsError;
use vms_media::SessionRoles;

/// Most days one `recordings.days` request may span.
pub const MAX_DAYS: i64 = 366;
/// Longest string `id` the ctl channel takes.
const MAX_ID: usize = 64;

/// The request type this module answers.
pub const REQUEST: &str = "recordings.days";

/// One day with recordings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedDay {
    pub day: NaiveDate,
    /// Seconds in the day's finished stretches of recording; the one still
    /// being written counts 0.
    pub seconds: i64,
}

/// Where recording days come from.
#[async_trait::async_trait]
pub trait DaySource: Send + Sync {
    /// The IANA name of the zone the camera's days are counted in, or `None`
    /// when there is no such camera.
    async fn time_zone(&self, camera: Uuid) -> Result<Option<String>, VmsError>;
    /// The days in `[from, to)` with recordings, oldest first.
    async fn days(
        &self,
        camera: Uuid,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<RecordedDay>, VmsError>;
    /// The start of the camera's oldest recording, in µs since 1970.
    async fn earliest(&self, camera: Uuid) -> Result<Option<i64>, VmsError>;
}

/// Days from the daily recording coverage, kept by the stat monitor.
pub struct RepoDays {
    pub cameras: vms_db::CameraRepo,
    pub coverage: vms_db::DailyRecordingCoverageRepo,
    pub recordings: vms_db::RecordingRepo,
    /// The `[recordings] timezone` default for cameras without their own.
    pub default_timezone: String,
}

#[async_trait::async_trait]
impl DaySource for RepoDays {
    async fn time_zone(&self, camera: Uuid) -> Result<Option<String>, VmsError> {
        Ok(self.cameras.get(camera).await?.map(|c| {
            vms_engine::time_helpers::camera_zone(c.timezone.as_deref(), &self.default_timezone)
                .name()
                .to_owned()
        }))
    }

    async fn days(
        &self,
        camera: Uuid,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<RecordedDay>, VmsError> {
        Ok(self
            .coverage
            .list_range(camera, from, to)
            .await?
            .into_iter()
            .filter(|d| d.chunk_count > 0)
            .map(|d| RecordedDay {
                day: d.day,
                seconds: d.coverage_seconds,
            })
            .collect())
    }

    async fn earliest(&self, camera: Uuid) -> Result<Option<i64>, VmsError> {
        Ok(self
            .recordings
            .earliest_start(camera)
            .await?
            .map(|t| t.timestamp_micros()))
    }
}

/// Answers `recordings.days`.
pub struct CtlRecordings {
    source: Arc<dyn DaySource>,
    roles: Arc<SessionRoles>,
}

impl CtlRecordings {
    pub fn new(source: Arc<dyn DaySource>, roles: Arc<SessionRoles>) -> Self {
        Self { source, roles }
    }

    /// The reply to a ctl request of `session_id`, or `None` when the request
    /// is not `recordings.days`.
    pub async fn handle(&self, session_id: &str, request: &[u8]) -> Option<String> {
        let Ok(Value::Object(m)) = serde_json::from_slice::<Value>(request) else {
            return None;
        };
        if m.get("type").and_then(Value::as_str) != Some(REQUEST) {
            return None;
        }
        let id = match m.get("id") {
            Some(Value::Number(n)) => Value::Number(n.clone()),
            Some(Value::String(s)) if s.len() <= MAX_ID => Value::String(s.clone()),
            _ => {
                return Some(error(
                    &Value::Null,
                    "bad_message",
                    "id must be a number or a short string",
                ))
            }
        };
        if m.get("v").and_then(Value::as_u64) != Some(1) {
            return Some(error(&id, "bad_version", "v must be 1"));
        }
        let Some(camera) = m
            .get("camera")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Uuid>().ok())
        else {
            return Some(error(&id, "bad_message", "camera must be a camera id"));
        };
        let (Ok(from), Ok(to)) = (date(m.get("from")), date(m.get("to"))) else {
            return Some(error(
                &id,
                "bad_message",
                "from and to must be null or dates as yyyy-mm-dd",
            ));
        };
        if !self.may_read(session_id) {
            return Some(error(&id, "denied", "recording days need recordings.read"));
        }
        let time_zone = match self.source.time_zone(camera).await {
            Ok(Some(zone)) => zone,
            Ok(None) => return Some(error(&id, "unknown_camera", "no such camera")),
            Err(e) => return Some(unavailable(&id, &e)),
        };
        let today = vms_engine::tz::Zone::get(&time_zone)
            .map(|z| chrono::Utc::now().with_timezone(&z).date_naive())
            .unwrap_or_else(|| chrono::Utc::now().date_naive());
        let (from, to) = match (from, to) {
            (Some(from), Some(to)) => (from, to),
            (Some(from), None) => (
                from,
                (from + Duration::days(MAX_DAYS)).min(today.succ_opt().unwrap_or(today)),
            ),
            (None, Some(to)) => (to - Duration::days(MAX_DAYS), to),
            (None, None) => {
                let to = today.succ_opt().unwrap_or(today);
                (to - Duration::days(MAX_DAYS), to)
            }
        };
        if from >= to || (to - from).num_days() > MAX_DAYS {
            return Some(error(
                &id,
                "bad_range",
                "from must be before to, at most 366 days apart",
            ));
        }
        let days = match self.source.days(camera, from, to).await {
            Ok(days) => days,
            Err(e) => return Some(unavailable(&id, &e)),
        };
        let earliest = match self.source.earliest(camera).await {
            Ok(earliest) => earliest,
            Err(e) => return Some(unavailable(&id, &e)),
        };
        Some(
            json!({
                "id": id,
                "type": REQUEST,
                "v": 1,
                "camera": camera.to_string(),
                "time_zone": time_zone,
                "from": from.to_string(),
                "to": to.to_string(),
                "earliest": earliest,
                "days": days.iter().map(|d| json!([d.day.to_string(), d.seconds])).collect::<Vec<_>>(),
            })
            .to_string(),
        )
    }

    fn may_read(&self, session_id: &str) -> bool {
        self.roles
            .owner(session_id)
            .is_some_and(|o| roles_can(&o.roles, Permission::RecordingsRead))
    }
}

/// A `from` or `to` field: left out or `null` is `None`.
fn date(v: Option<&Value>) -> Result<Option<NaiveDate>, ()> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .map(Some)
            .map_err(|_| ()),
        Some(_) => Err(()),
    }
}

fn unavailable(id: &Value, e: &VmsError) -> String {
    tracing::warn!(error = %e, "Could not read recording days for a ctl request");
    error(id, "unavailable", "the recording days are unavailable")
}

fn error(id: &Value, code: &str, message: &str) -> String {
    json!({ "id": id, "type": "error", "v": 1, "code": code, "message": message }).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use vms_media::SessionOwner;

    /// Days and an earliest recording for camera 1 only, in Europe/Berlin.
    struct Fixed {
        days: Vec<RecordedDay>,
        asked: Mutex<Vec<(NaiveDate, NaiveDate)>>,
    }

    #[async_trait::async_trait]
    impl DaySource for Fixed {
        async fn time_zone(&self, camera: Uuid) -> Result<Option<String>, VmsError> {
            Ok((camera == Uuid::from_u128(1)).then(|| "Europe/Berlin".to_owned()))
        }
        async fn days(
            &self,
            _: Uuid,
            from: NaiveDate,
            to: NaiveDate,
        ) -> Result<Vec<RecordedDay>, VmsError> {
            self.asked.lock().unwrap().push((from, to));
            Ok(self
                .days
                .iter()
                .filter(|d| d.day >= from && d.day < to)
                .cloned()
                .collect())
        }
        async fn earliest(&self, _: Uuid) -> Result<Option<i64>, VmsError> {
            Ok(Some(1_767_225_600_000_000))
        }
    }

    fn d(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    fn owner(role: &str) -> SessionOwner {
        SessionOwner {
            user_id: Uuid::new_v4(),
            roles: vec![role.into()],
            sign_in: None,
            issued_at: None,
        }
    }

    fn setup() -> (CtlRecordings, Arc<Fixed>) {
        let source = Arc::new(Fixed {
            days: vec![
                RecordedDay {
                    day: d("2026-12-30"),
                    seconds: 86_400,
                },
                RecordedDay {
                    day: d("2026-12-31"),
                    seconds: 3_600,
                },
            ],
            asked: Mutex::new(Vec::new()),
        });
        let roles = Arc::new(SessionRoles::default());
        roles.insert("s1", owner("viewer"));
        (CtlRecordings::new(source.clone(), roles), source)
    }

    async fn ask(ctl: &CtlRecordings, session: &str, m: Value) -> Option<Value> {
        let reply = ctl.handle(session, m.to_string().as_bytes()).await?;
        assert!(reply.len() < 16 << 10);
        Some(serde_json::from_str(&reply).unwrap())
    }

    fn cam1() -> String {
        Uuid::from_u128(1).to_string()
    }

    #[tokio::test]
    async fn a_range_lists_its_days_the_zone_and_the_earliest_recording() {
        let (ctl, _) = setup();
        let reply = ask(
            &ctl,
            "s1",
            json!({"id": 9, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2026-12-01", "to": "2027-01-01"}),
        )
        .await
        .unwrap();
        assert_eq!(
            reply,
            json!({
                "id": 9,
                "type": "recordings.days",
                "v": 1,
                "camera": cam1(),
                "time_zone": "Europe/Berlin",
                "from": "2026-12-01",
                "to": "2027-01-01",
                "earliest": 1_767_225_600_000_000_i64,
                "days": [["2026-12-30", 86_400], ["2026-12-31", 3_600]],
            })
        );
    }

    #[tokio::test]
    async fn left_out_bounds_cover_the_last_366_days_up_to_today() {
        let (ctl, source) = setup();
        let reply = ask(
            &ctl,
            "s1",
            json!({"id": "a", "type": "recordings.days", "v": 1, "camera": cam1()}),
        )
        .await
        .unwrap();
        let today = chrono::Utc::now()
            .with_timezone(&vms_engine::tz::Zone::get("Europe/Berlin").unwrap())
            .date_naive();
        let (from, to) = source.asked.lock().unwrap()[0];
        assert_eq!(to, today.succ_opt().unwrap());
        assert_eq!((to - from).num_days(), MAX_DAYS);
        assert_eq!(reply["to"], to.to_string());
        assert_eq!(reply["from"], from.to_string());

        ask(&ctl, "s1", json!({"id": 2, "type": "recordings.days", "v": 1, "camera": cam1(), "to": "2027-01-01"})).await;
        assert_eq!(
            source.asked.lock().unwrap()[1],
            (d("2025-12-31"), d("2027-01-01"))
        );
        ask(&ctl, "s1", json!({"id": 3, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2020-01-01"})).await;
        assert_eq!(
            source.asked.lock().unwrap()[2],
            (d("2020-01-01"), d("2021-01-01"))
        );
    }

    #[tokio::test]
    async fn a_full_year_of_days_fits_in_one_message() {
        let first = d("2026-01-01");
        let source = Arc::new(Fixed {
            days: (0..MAX_DAYS)
                .map(|n| RecordedDay {
                    day: first + Duration::days(n),
                    seconds: 90_000,
                })
                .collect(),
            asked: Mutex::new(Vec::new()),
        });
        let roles = Arc::new(SessionRoles::default());
        roles.insert("s1", owner("viewer"));
        let ctl = CtlRecordings::new(source, roles);
        let id = "i".repeat(64);
        let reply = ask(
            &ctl,
            "s1",
            json!({"id": id, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2026-01-01", "to": "2027-01-02"}),
        )
        .await
        .unwrap();
        assert_eq!(reply["days"].as_array().unwrap().len(), MAX_DAYS as usize);
    }

    #[tokio::test]
    async fn bad_requests_get_the_matching_error_and_other_types_are_left_alone() {
        let (ctl, _) = setup();
        assert_eq!(
            ask(&ctl, "s1", json!({"id": 1, "type": "cameras.list", "v": 1})).await,
            None
        );
        assert_eq!(ctl.handle("s1", b"[1]").await, None);
        let cases = [
            (
                json!({"id": [1], "type": "recordings.days", "v": 1, "camera": cam1()}),
                "bad_message",
                Value::Null,
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 2, "camera": cam1()}),
                "bad_version",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1}),
                "bad_message",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": "x"}),
                "bad_message",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2026-13-01"}),
                "bad_message",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": cam1(), "to": 20270101}),
                "bad_message",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2027-01-01", "to": "2027-01-01"}),
                "bad_range",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": cam1(), "from": "2025-01-01", "to": "2027-01-01"}),
                "bad_range",
                json!(1),
            ),
            (
                json!({"id": 1, "type": "recordings.days", "v": 1, "camera": Uuid::from_u128(2).to_string()}),
                "unknown_camera",
                json!(1),
            ),
        ];
        for (request, code, id) in cases {
            let reply = ask(&ctl, "s1", request.clone()).await.unwrap();
            assert_eq!(
                (
                    reply["type"].clone(),
                    reply["code"].clone(),
                    reply["id"].clone()
                ),
                (json!("error"), json!(code), id),
                "{request}"
            );
        }
    }

    #[tokio::test]
    async fn sessions_without_recordings_read_or_an_owner_are_denied() {
        let (ctl, _) = setup();
        let request = json!({"id": 1, "type": "recordings.days", "v": 1, "camera": cam1()});
        ctl.roles.insert("none", owner("no-such-role"));
        for session in ["none", "unknown-session"] {
            let reply = ask(&ctl, session, request.clone()).await.unwrap();
            assert_eq!(reply["code"], "denied", "{session}");
        }
        for role in ["viewer", "auditor", "operator", "admin"] {
            ctl.roles.insert(role, owner(role));
            let reply = ask(&ctl, role, request.clone()).await.unwrap();
            assert_eq!(reply["type"], "recordings.days", "{role}");
        }
    }

    #[tokio::test]
    async fn days_come_from_the_coverage_rows_with_recordings_in_the_cameras_zone() {
        use sea_orm_migration::MigratorTrait;
        use vms_db::entities::camera::{LiveViewStream, MotionDetectionMode, RingBufferStorage};
        use vms_db::repos::daily_recording_coverage::UpsertDailyCoverage;
        use vms_db::repos::recording::OpenChunk;

        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        let cameras = vms_db::CameraRepo::new(db.clone(), vms_db::Crypto::from_key([7u8; 32]));
        let camera = cameras
            .create(vms_db::repos::camera::CreateCamera {
                name: "Gate".into(),
                description: None,
                rtsp_url: "rtsp://example.invalid/main".into(),
                sub_rtsp_url: None,
                manufacturer: None,
                model: None,
                username: None,
                password: None,
                extra_config: json!({}),
                ring_buffer_duration_secs: 0,
                ring_buffer_storage: RingBufferStorage::Memory,
                enabled: false,
                motion_detection_enabled: false,
                thumbnails_enabled: false,
                live_view_stream: LiveViewStream::Sub,
                motion_detection_mode: MotionDetectionMode::Keyframes,
                groups: Vec::new(),
            })
            .await
            .unwrap();
        let coverage = vms_db::DailyRecordingCoverageRepo::new(db.clone());
        for (day, seconds, chunks, purged) in [
            ("2026-12-29", 0, 0, true),
            ("2026-12-30", 7_200, 12, false),
            ("2026-12-31", 0, 1, false),
        ] {
            coverage
                .upsert(UpsertDailyCoverage {
                    camera_id: camera.id,
                    day: d(day),
                    coverage_seconds: seconds,
                    session_ranges: json!([]),
                    chunk_count: chunks,
                    total_size_bytes: None,
                    is_finalized: true,
                    purged_by_retention: purged,
                })
                .await
                .unwrap();
        }
        let recordings = vms_db::RecordingRepo::new(db);
        let start = chrono::DateTime::parse_from_rfc3339("2026-12-30T08:00:00+01:00").unwrap();
        recordings
            .open_chunk(OpenChunk {
                camera_id: camera.id,
                file_path: "/rec/a.mp4".into(),
                chunk_index: 0,
                start_time: start,
                codec: None,
            })
            .await
            .unwrap();
        let roles = Arc::new(SessionRoles::default());
        roles.insert("s1", owner("viewer"));
        let ctl = CtlRecordings::new(
            Arc::new(RepoDays {
                cameras,
                coverage,
                recordings,
                default_timezone: "Europe/Berlin".into(),
            }),
            roles,
        );

        let reply = ask(
            &ctl,
            "s1",
            json!({"id": 1, "type": "recordings.days", "v": 1, "camera": camera.id.to_string(), "from": "2026-12-01", "to": "2027-01-01"}),
        )
        .await
        .unwrap();
        assert_eq!(reply["time_zone"], "Europe/Berlin");
        assert_eq!(reply["earliest"], start.timestamp_micros());
        assert_eq!(
            reply["days"],
            json!([["2026-12-30", 7_200], ["2026-12-31", 0]])
        );
        let unknown = ask(
            &ctl,
            "s1",
            json!({"id": 2, "type": "recordings.days", "v": 1, "camera": Uuid::new_v4().to_string()}),
        )
        .await
        .unwrap();
        assert_eq!(unknown["code"], "unknown_camera");
    }
}
