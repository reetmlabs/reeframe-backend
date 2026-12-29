use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ActiveValue::NotSet, ActiveValue::Set, ColumnTrait, Condition,
    DatabaseConnection, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};
use uuid::Uuid;
use vms_core::system_event::{Severity, Subject, SystemEvent, SystemEventKind};
use vms_core::VmsError;

use super::db_err;
use crate::entities::event::{self, ActiveModel};

// -- Input types --

pub struct CreateEvent {
    pub camera_id: Uuid,
    pub event_type: String,
    pub payload: serde_json::Value,
    pub occurred_at: chrono::DateTime<chrono::FixedOffset>,
}

/// The most events one page holds.
pub const MAX_EVENT_PAGE: u64 = 200;

/// Which events to list across cameras; every field narrows the list.
#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub camera_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    /// `info`, `warning` or `error`.
    pub severities: Vec<String>,
    pub from: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub to: Option<chrono::DateTime<chrono::FixedOffset>>,
    /// `Some(false)` lists only unacknowledged events.
    pub acknowledged: Option<bool>,
    /// Only events after this cursor in newest-first order.
    pub before: Option<EventCursor>,
    /// Page size, 1 to [`MAX_EVENT_PAGE`].
    pub limit: u64,
}

/// A position in the newest-first event list: the last event's time and id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventCursor {
    pub occurred_at: chrono::DateTime<chrono::FixedOffset>,
    pub id: Uuid,
}

impl EventCursor {
    /// The opaque form the API hands out: nanoseconds and id.
    pub fn encode(&self) -> String {
        let nanos = self.occurred_at.timestamp_nanos_opt().unwrap_or_default();
        format!("{nanos}_{}", self.id)
    }

    pub fn decode(s: &str) -> Option<Self> {
        let (nanos, id) = s.split_once('_')?;
        let occurred_at = chrono::DateTime::from_timestamp_nanos(nanos.parse().ok()?);
        Some(Self {
            occurred_at: occurred_at.fixed_offset(),
            id: id.parse().ok()?,
        })
    }
}

/// One page of events, newest first.
#[derive(Debug, Clone)]
pub struct EventPage {
    pub events: Vec<event::Model>,
    pub next_cursor: Option<EventCursor>,
}

/// Who acknowledges, and why.
#[derive(Debug, Clone)]
pub struct Acknowledgement {
    pub user_id: Uuid,
    pub user_name: String,
    pub note: Option<String>,
}

// -- Repository --

#[derive(Clone)]
pub struct EventsRepo {
    db: DatabaseConnection,
}

impl EventsRepo {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    pub async fn record(&self, input: CreateEvent) -> Result<event::Model, VmsError> {
        ActiveModel {
            id: Set(Uuid::new_v4()),
            camera_id: Set(Some(input.camera_id)),
            event_type: Set(input.event_type),
            payload: Set(input.payload),
            occurred_at: Set(input.occurred_at),
            created_at: Set(super::now()),
            acknowledged_at: NotSet,
            acknowledged_by: NotSet,
            acknowledged_by_name: NotSet,
            acknowledge_note: NotSet,
            severity: Set(Severity::Info.as_str().to_owned()),
            message: Set(None),
            subject_type: Set(Some("camera".to_owned())),
            subject_id: Set(Some(input.camera_id)),
            subject_name: Set(None),
        }
        .insert(&self.db)
        .await
        .map_err(db_err)
    }

    /// Stores a system event; one about a camera is listed with the camera's
    /// events and goes when the camera is deleted.
    pub async fn record_system(&self, event: &SystemEvent) -> Result<event::Model, VmsError> {
        let (camera_id, subject_type, subject_id, subject_name) = match &event.subject {
            Subject::Camera { id, name } => (Some(*id), Some("camera"), Some(*id), Some(name)),
            Subject::Pipeline { id, name } => (None, Some("pipeline"), Some(*id), Some(name)),
            Subject::None => (None, None, None, None),
        };
        ActiveModel {
            id: Set(Uuid::new_v4()),
            camera_id: Set(camera_id),
            event_type: Set(event.kind.as_str().to_owned()),
            payload: Set(event.details.clone()),
            occurred_at: Set(event.occurred_at.fixed_offset()),
            created_at: Set(super::now()),
            acknowledged_at: NotSet,
            acknowledged_by: NotSet,
            acknowledged_by_name: NotSet,
            acknowledge_note: NotSet,
            severity: Set(event.severity().as_str().to_owned()),
            message: Set(Some(event.message.clone())),
            subject_type: Set(subject_type.map(str::to_owned)),
            subject_id: Set(subject_id),
            subject_name: Set(subject_name.cloned()),
        }
        .insert(&self.db)
        .await
        .map_err(db_err)
    }

    /// The newest event of any of `kinds`, so state such as a low disk
    /// carries over a restart.
    pub async fn latest_of(
        &self,
        kinds: &[SystemEventKind],
    ) -> Result<Option<event::Model>, VmsError> {
        event::Entity::find()
            .filter(event::Column::EventType.is_in(kinds.iter().map(|k| k.as_str())))
            .order_by_desc(event::Column::OccurredAt)
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    pub async fn get(&self, id: Uuid) -> Result<Option<event::Model>, VmsError> {
        event::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    /// Markers for the scrub timeline: every event for `camera_id` in
    /// `[from, to)`, optionally narrowed to specific `event_types` (empty
    /// = no filter) and to acknowledged or unacknowledged ones, oldest first.
    pub async fn list_for_camera(
        &self,
        camera_id: Uuid,
        from: chrono::DateTime<chrono::FixedOffset>,
        to: chrono::DateTime<chrono::FixedOffset>,
        event_types: &[String],
        acknowledged: Option<bool>,
    ) -> Result<Vec<event::Model>, VmsError> {
        let mut query = event::Entity::find()
            .filter(event::Column::CameraId.eq(camera_id))
            .filter(event::Column::OccurredAt.gte(from))
            .filter(event::Column::OccurredAt.lt(to));
        if !event_types.is_empty() {
            query = query.filter(event::Column::EventType.is_in(event_types.iter().cloned()));
        }
        if let Some(ack) = acknowledged {
            query = query.filter(acknowledged_is(ack));
        }
        query
            .order_by_asc(event::Column::OccurredAt)
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Events across cameras for the Events inbox, newest first.
    pub async fn list(&self, filter: &EventFilter) -> Result<EventPage, VmsError> {
        let limit = filter.limit.clamp(1, MAX_EVENT_PAGE);
        let mut events = inbox_query(filter, limit)
            .all(&self.db)
            .await
            .map_err(db_err)?;
        let next_cursor = if events.len() as u64 > limit {
            events.truncate(limit as usize);
            events.last().map(|e| EventCursor {
                occurred_at: e.occurred_at,
                id: e.id,
            })
        } else {
            None
        };
        Ok(EventPage {
            events,
            next_cursor,
        })
    }

    /// Acknowledges the events in `ids` that aren't yet; an event keeps its
    /// first acknowledgement. Returns the ids that exist, acknowledged now or
    /// before.
    pub async fn acknowledge(
        &self,
        ids: &[Uuid],
        ack: &Acknowledgement,
    ) -> Result<Vec<Uuid>, VmsError> {
        use event::Column;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        event::Entity::update_many()
            .col_expr(Column::AcknowledgedAt, Expr::value(super::now()))
            .col_expr(Column::AcknowledgedBy, Expr::value(ack.user_id))
            .col_expr(
                Column::AcknowledgedByName,
                Expr::value(ack.user_name.clone()),
            )
            .col_expr(Column::AcknowledgeNote, Expr::value(ack.note.clone()))
            .filter(Column::Id.is_in(ids.iter().copied()))
            .filter(Column::AcknowledgedAt.is_null())
            .exec(&self.db)
            .await
            .map_err(db_err)?;
        event::Entity::find()
            .select_only()
            .column(Column::Id)
            .filter(Column::Id.is_in(ids.iter().copied()))
            .into_tuple()
            .all(&self.db)
            .await
            .map_err(db_err)
    }
}

fn acknowledged_is(ack: bool) -> sea_orm::sea_query::SimpleExpr {
    if ack {
        event::Column::AcknowledgedAt.is_not_null()
    } else {
        event::Column::AcknowledgedAt.is_null()
    }
}

// -- Tests --

/// The inbox query for one page of `limit` events plus one to detect more.
fn inbox_query(filter: &EventFilter, limit: u64) -> sea_orm::Select<event::Entity> {
    use event::Column;
    let mut query = event::Entity::find();
    if !filter.camera_ids.is_empty() {
        query = query.filter(Column::CameraId.is_in(filter.camera_ids.iter().copied()));
    }
    if !filter.event_types.is_empty() {
        query = query.filter(Column::EventType.is_in(filter.event_types.iter().cloned()));
    }
    if !filter.severities.is_empty() {
        query = query.filter(Column::Severity.is_in(filter.severities.iter().cloned()));
    }
    if let Some(from) = filter.from {
        query = query.filter(Column::OccurredAt.gte(from));
    }
    if let Some(to) = filter.to {
        query = query.filter(Column::OccurredAt.lt(to));
    }
    if let Some(ack) = filter.acknowledged {
        query = query.filter(acknowledged_is(ack));
    }
    if let Some(c) = filter.before {
        query = query.filter(
            Condition::any()
                .add(Column::OccurredAt.lt(c.occurred_at))
                .add(
                    Condition::all()
                        .add(Column::OccurredAt.eq(c.occurred_at))
                        .add(Column::Id.lt(c.id)),
                ),
        );
    }
    query
        .order_by_desc(Column::OccurredAt)
        .order_by_desc(Column::Id)
        .limit(limit + 1)
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};
    use sea_orm_migration::MigratorTrait;

    use super::*;
    use crate::{
        crypto::Crypto,
        entities::camera::RingBufferStorage,
        migration::Migrator,
        repos::camera::{CameraRepo, CreateCamera},
    };

    async fn test_db() -> DatabaseConnection {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        db
    }

    async fn create_camera(db: &DatabaseConnection) -> Uuid {
        let repo = CameraRepo::new(db.clone(), Crypto::from_key([0u8; 32]));
        repo.create(CreateCamera {
            name: "cam".into(),
            description: None,
            rtsp_url: "rtsp://example.invalid/stream".into(),
            sub_rtsp_url: None,
            manufacturer: None,
            model: None,
            username: None,
            password: None,
            extra_config: serde_json::json!({}),
            ring_buffer_duration_secs: 300,
            ring_buffer_storage: RingBufferStorage::Memory,
            enabled: true,
            motion_detection_enabled: true,
            thumbnails_enabled: false,
            live_view_stream: crate::entities::camera::LiveViewStream::Sub,
            motion_detection_mode: crate::entities::camera::MotionDetectionMode::Keyframes,
            groups: Vec::new(),
        })
        .await
        .unwrap()
        .id
    }

    fn at(offset_secs: i64) -> chrono::DateTime<chrono::FixedOffset> {
        (Utc::now() + Duration::seconds(offset_secs)).fixed_offset()
    }

    #[tokio::test]
    async fn record_round_trips() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db);

        let recorded = repo
            .record(CreateEvent {
                camera_id,
                event_type: "motion_started".into(),
                payload: serde_json::json!({"score": 0.9}),
                occurred_at: at(0),
            })
            .await
            .unwrap();

        assert_eq!(recorded.camera_id, Some(camera_id));
        assert_eq!(recorded.severity, "info");
        assert_eq!(recorded.subject_id, Some(camera_id));
        assert_eq!(recorded.event_type, "motion_started");
        assert_eq!(recorded.payload, serde_json::json!({"score": 0.9}));
    }

    #[tokio::test]
    async fn list_for_camera_is_scoped_to_the_time_range_and_ordered() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db);

        for (offset, event_type) in [
            (-100, "signal_lost"),
            (-10, "motion_started"),
            (10, "motion_stopped"),
            (200, "scene_change"), // outside the queried range
        ] {
            repo.record(CreateEvent {
                camera_id,
                event_type: event_type.into(),
                payload: serde_json::json!({}),
                occurred_at: at(offset),
            })
            .await
            .unwrap();
        }

        let events = repo
            .list_for_camera(camera_id, at(-50), at(50), &[], None)
            .await
            .unwrap();

        assert_eq!(
            events
                .iter()
                .map(|e| e.event_type.as_str())
                .collect::<Vec<_>>(),
            vec!["motion_started", "motion_stopped"]
        );
    }

    #[tokio::test]
    async fn list_for_camera_filters_by_event_type() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db);

        for event_type in ["motion_started", "tamper_detected"] {
            repo.record(CreateEvent {
                camera_id,
                event_type: event_type.into(),
                payload: serde_json::json!({}),
                occurred_at: at(0),
            })
            .await
            .unwrap();
        }

        let events = repo
            .list_for_camera(
                camera_id,
                at(-10),
                at(10),
                &["tamper_detected".to_string()],
                None,
            )
            .await
            .unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_type, "tamper_detected");
    }

    async fn record_at(repo: &EventsRepo, camera_id: Uuid, offset: i64) -> Uuid {
        repo.record(CreateEvent {
            camera_id,
            event_type: "motion_started".into(),
            payload: serde_json::json!({}),
            occurred_at: at(offset),
        })
        .await
        .unwrap()
        .id
    }

    #[tokio::test]
    async fn acknowledging_keeps_the_first_acknowledgement() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db);
        let a = record_at(&repo, camera_id, -2).await;
        let b = record_at(&repo, camera_id, -1).await;
        let ack = |name: &str, note: Option<&str>| Acknowledgement {
            user_id: Uuid::new_v4(),
            user_name: name.into(),
            note: note.map(str::to_owned),
        };

        let found = repo
            .acknowledge(&[a, Uuid::new_v4()], &ack("alice", Some("checked")))
            .await
            .unwrap();
        assert_eq!(found, [a]);
        let found = repo.acknowledge(&[a, b], &ack("bob", None)).await.unwrap();
        assert_eq!(found.len(), 2);

        let a = repo.get(a).await.unwrap().unwrap();
        assert_eq!(a.acknowledged_by_name.as_deref(), Some("alice"));
        assert_eq!(a.acknowledge_note.as_deref(), Some("checked"));
        assert!(a.acknowledged_at.is_some());
        let b = repo.get(b).await.unwrap().unwrap();
        assert_eq!(b.acknowledged_by_name.as_deref(), Some("bob"));
        assert_eq!(b.acknowledge_note, None);
    }

    #[tokio::test]
    async fn the_inbox_lists_newest_first_in_pages_and_filters_unacknowledged() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let other = create_camera(&db).await;
        let repo = EventsRepo::new(db);
        let mut ids = Vec::new();
        for offset in -5..0 {
            ids.push(record_at(&repo, camera_id, offset).await);
        }
        record_at(&repo, other, 0).await;
        repo.acknowledge(
            &[ids[4]],
            &Acknowledgement {
                user_id: Uuid::new_v4(),
                user_name: "alice".into(),
                note: None,
            },
        )
        .await
        .unwrap();

        let mut filter = EventFilter {
            camera_ids: vec![camera_id],
            limit: 2,
            ..Default::default()
        };
        let mut seen = Vec::new();
        loop {
            let page = repo.list(&filter).await.unwrap();
            seen.extend(page.events.iter().map(|e| e.id));
            match page.next_cursor {
                Some(c) => {
                    let c = EventCursor::decode(&c.encode()).unwrap();
                    filter.before = Some(c);
                }
                None => break,
            }
        }
        let newest_first: Vec<_> = ids.iter().rev().copied().collect();
        assert_eq!(seen, newest_first);

        let unacked = repo
            .list(&EventFilter {
                camera_ids: vec![camera_id],
                acknowledged: Some(false),
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(unacked.events.len(), 4);
        assert!(unacked.events.iter().all(|e| e.id != ids[4]));
        let all = repo
            .list(&EventFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(all.events.len(), 6);
    }

    #[tokio::test]
    async fn deleting_a_camera_cascades_its_events() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db.clone());
        repo.record(CreateEvent {
            camera_id,
            event_type: "motion_started".into(),
            payload: serde_json::json!({}),
            occurred_at: at(0),
        })
        .await
        .unwrap();

        crate::entities::camera::Entity::delete_by_id(camera_id)
            .exec(&db)
            .await
            .unwrap();

        let events = repo
            .list_for_camera(camera_id, at(-10), at(10), &[], None)
            .await
            .unwrap();
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn system_events_are_listed_with_their_subject_and_severity() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = EventsRepo::new(db);
        let offline = SystemEvent::new(
            SystemEventKind::CameraOffline,
            Subject::Camera {
                id: camera_id,
                name: "Door".into(),
            },
            "Camera Door is offline: refused",
        );
        let stored = repo.record_system(&offline).await.unwrap();
        assert_eq!(stored.camera_id, Some(camera_id));
        assert_eq!(stored.event_type, "camera_offline");
        assert_eq!(stored.severity, "error");
        assert_eq!(stored.subject_name.as_deref(), Some("Door"));
        let disk = SystemEvent::new(SystemEventKind::DiskLow, Subject::None, "Disk low");
        let disk = repo.record_system(&disk).await.unwrap();
        assert_eq!(disk.camera_id, None);
        assert_eq!(disk.subject_type, None);

        let warnings = repo
            .list(&EventFilter {
                severities: vec!["warning".into()],
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(warnings.events.len(), 1);
        assert_eq!(warnings.events[0].id, disk.id);
        let latest = repo
            .latest_of(&[SystemEventKind::DiskLow, SystemEventKind::DiskRecovered])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.id, disk.id);
    }

    #[tokio::test]
    async fn timeline_filter_by_cameras_and_window_uses_the_camera_time_index() {
        use sea_orm::{ConnectionTrait, DbBackend, QueryTrait, Statement};

        let db = test_db().await;
        let now = Utc::now().fixed_offset();
        let filter = EventFilter {
            camera_ids: vec![Uuid::new_v4(), Uuid::new_v4()],
            from: Some(now - chrono::Duration::hours(3)),
            to: Some(now),
            limit: MAX_EVENT_PAGE,
            ..Default::default()
        };
        let stmt = inbox_query(&filter, MAX_EVENT_PAGE).build(DbBackend::Sqlite);
        let plan = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                format!("EXPLAIN QUERY PLAN {}", stmt.sql),
                stmt.values.unwrap(),
            ))
            .await
            .unwrap();
        let detail: Vec<String> = plan
            .iter()
            .map(|row| row.try_get::<String>("", "detail").unwrap())
            .collect();
        assert!(
            detail
                .iter()
                .any(|d| d.contains("idx_events_camera_time") && d.contains("occurred_at")),
            "{detail:?}"
        );
    }
}
