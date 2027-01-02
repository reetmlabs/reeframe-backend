use sea_orm::{
    prelude::DateTimeWithTimeZone, ActiveModelTrait, ActiveValue::Set, ColumnTrait, Condition,
    DatabaseConnection, EntityTrait, Order, QueryFilter, QueryOrder, QuerySelect,
};
use uuid::Uuid;
use vms_core::VmsError;

use crate::entities::recording::{self, ActiveModel};

use super::{db_err, now};

// -- Input types --

pub struct OpenChunk {
    pub camera_id: Uuid,
    pub file_path: String,
    pub chunk_index: i32,
    pub start_time: DateTimeWithTimeZone,
    pub codec: Option<String>,
}

/// `(camera_id, start_time, end_time)` of one chunk; `end_time` is `None`
/// while it is being written.
pub type ChunkSpan = (Uuid, DateTimeWithTimeZone, Option<DateTimeWithTimeZone>);

fn span_columns() -> sea_orm::Select<recording::Entity> {
    recording::Entity::find().select_only().columns([
        recording::Column::CameraId,
        recording::Column::StartTime,
        recording::Column::EndTime,
    ])
}

fn spans_starting_in(
    camera_ids: &[Uuid],
    from: DateTimeWithTimeZone,
    to: DateTimeWithTimeZone,
) -> sea_orm::Select<recording::Entity> {
    span_columns()
        .filter(recording::Column::CameraId.is_in(camera_ids.iter().copied()))
        .filter(recording::Column::StartTime.gte(from))
        .filter(recording::Column::StartTime.lt(to))
}

fn last_span_before(
    camera_id: Uuid,
    from: DateTimeWithTimeZone,
) -> sea_orm::Select<recording::Entity> {
    span_columns()
        .filter(recording::Column::CameraId.eq(camera_id))
        .filter(recording::Column::StartTime.lt(from))
        .order_by_desc(recording::Column::StartTime)
        .limit(1)
}

// -- Repository --

#[derive(Clone)]
pub struct RecordingRepo {
    db: DatabaseConnection,
}

impl RecordingRepo {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    /// Insert a row as soon as `splitmuxsink` opens a new fragment
    /// (`format-location-full`). That is the only point that gives the real
    /// wall-clock start of a chunk; deriving it from filenames or chunk-index math
    /// would drift silently across reconnects.
    pub async fn open_chunk(&self, input: OpenChunk) -> Result<recording::Model, VmsError> {
        ActiveModel {
            id: Set(Uuid::new_v4()),
            camera_id: Set(input.camera_id),
            file_path: Set(input.file_path),
            chunk_index: Set(input.chunk_index),
            start_time: Set(input.start_time),
            end_time: Set(None),
            size_bytes: Set(None),
            codec: Set(input.codec),
            created_at: Set(now()),
        }
        .insert(&self.db)
        .await
        .map_err(db_err)
    }

    /// Backfill `end_time`/`size_bytes` when `splitmuxsink-fragment-closed`
    /// fires and the previous file is finalized on disk.
    ///
    /// Looked up by `(camera_id, file_path)` instead of a DB id because the
    /// `vms-media` producer of this event has no DB access by design (see
    /// `vms_core::RecordingChunkEvent`) and never learns the row's generated id.
    /// The still-open row for a given path is always unique.
    pub async fn close_chunk_by_path(
        &self,
        camera_id: Uuid,
        file_path: &str,
        end_time: DateTimeWithTimeZone,
        size_bytes: i64,
    ) -> Result<(), VmsError> {
        // This crate has no `tracing` dependency, so a missing match is returned
        // as an error for the caller to log instead of being swallowed here.
        let row = recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::FilePath.eq(file_path))
            .filter(recording::Column::EndTime.is_null())
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or_else(|| {
                VmsError::NotFound(format!(
                    "no open recording row for camera {camera_id} at path {file_path}"
                ))
            })?;

        let mut active: ActiveModel = row.into();
        active.end_time = Set(Some(end_time));
        active.size_bytes = Set(Some(size_bytes));
        active.update(&self.db).await.map_err(db_err)?;
        Ok(())
    }

    /// Delete the still-open row for a fragment that `splitmuxsink` opened but
    /// never wrote real data to (`RecordingChunkEvent::Discarded`). Such a
    /// fragment is a byproduct of a reconnect bug, not footage, so it is removed
    /// from the index instead of being backfilled with zero duration and size.
    pub async fn discard_open_chunk(
        &self,
        camera_id: Uuid,
        file_path: &str,
    ) -> Result<(), VmsError> {
        recording::Entity::delete_many()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::FilePath.eq(file_path))
            .filter(recording::Column::EndTime.is_null())
            .exec(&self.db)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Chunks overlapping `[from, to)`. A chunk still being written
    /// (`end_time IS NULL`) has an unbounded effective end, so it overlaps
    /// whenever it already started before `to`.
    pub async fn list_for_camera(
        &self,
        camera_id: Uuid,
        from: DateTimeWithTimeZone,
        to: DateTimeWithTimeZone,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::StartTime.lt(to))
            .filter(
                Condition::any()
                    .add(recording::Column::EndTime.is_null())
                    .add(recording::Column::EndTime.gt(from)),
            )
            .order_by_asc(recording::Column::StartTime)
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Chunks whose `start_time` falls in `[from, to)`, oldest first. Unlike
    /// [`Self::list_for_camera`] this is not overlap-based: each chunk belongs to
    /// the day its start falls on and is never split across a day boundary,
    /// matching the daily-coverage aggregator and the frontend's
    /// `dailySummaries()`.
    pub async fn list_starting_in_range_for_camera(
        &self,
        camera_id: Uuid,
        from: DateTimeWithTimeZone,
        to: DateTimeWithTimeZone,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::StartTime.gte(from))
            .filter(recording::Column::StartTime.lt(to))
            .order_by_asc(recording::Column::StartTime)
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Resolve an instant to the chunk covering it: `start_time <= at` and
    /// (`end_time IS NULL` or `at < end_time`), which includes the chunk
    /// currently being written.
    ///
    /// Ordered by `start_time DESC` in case several rows match (e.g. a chunk
    /// orphaned mid-recording with `end_time` never set). The most recently
    /// started match is the current chunk.
    pub async fn resolve_at(
        &self,
        camera_id: Uuid,
        at: DateTimeWithTimeZone,
    ) -> Result<Option<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::StartTime.lte(at))
            .filter(
                Condition::any()
                    .add(recording::Column::EndTime.is_null())
                    .add(recording::Column::EndTime.gt(at)),
            )
            .order_by_desc(recording::Column::StartTime)
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    /// When [`Self::resolve_at`] finds no covering chunk (a gap: the camera was
    /// offline, or `at` is outside the recorded history), the nearest chunk
    /// boundaries on either side, so the caller can offer "jump to nearest
    /// available footage".
    pub async fn nearest_boundaries(
        &self,
        camera_id: Uuid,
        at: DateTimeWithTimeZone,
    ) -> Result<(Option<recording::Model>, Option<recording::Model>), VmsError> {
        let before = recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::EndTime.lte(at))
            .order_by_desc(recording::Column::EndTime)
            .limit(1)
            .one(&self.db)
            .await
            .map_err(db_err)?;

        let after = recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::StartTime.gte(at))
            .order_by_asc(recording::Column::StartTime)
            .limit(1)
            .one(&self.db)
            .await
            .map_err(db_err)?;

        Ok((before, after))
    }

    /// Start and end of every chunk of `camera_ids` that overlaps `[from, to)`,
    /// ordered by camera then start. Only the two times are read, through the
    /// `(camera_id, start_time)` index: a range scan for chunks starting in
    /// the window plus one lookup per camera for a chunk that began before it.
    pub async fn spans_for_cameras(
        &self,
        camera_ids: &[Uuid],
        from: DateTimeWithTimeZone,
        to: DateTimeWithTimeZone,
    ) -> Result<Vec<ChunkSpan>, VmsError> {
        if camera_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut spans: Vec<ChunkSpan> = spans_starting_in(camera_ids, from, to)
            .into_tuple()
            .all(&self.db)
            .await
            .map_err(db_err)?;

        for &camera_id in camera_ids {
            let before: Option<ChunkSpan> = last_span_before(camera_id, from)
                .into_tuple()
                .one(&self.db)
                .await
                .map_err(db_err)?;
            if let Some(span) = before.filter(|s| s.2.is_none_or(|end| end > from)) {
                spans.push(span);
            }
        }
        spans.sort_by_key(|&(camera_id, start, _)| (camera_id, start));
        Ok(spans)
    }

    pub async fn get(&self, id: Uuid) -> Result<recording::Model, VmsError> {
        recording::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or(VmsError::RecordingNotFound(id))
    }

    /// Start of the camera's oldest chunk still in the database, if any.
    pub async fn earliest_start(
        &self,
        camera_id: Uuid,
    ) -> Result<Option<DateTimeWithTimeZone>, VmsError> {
        Ok(recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .order_by_asc(recording::Column::StartTime)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .map(|r| r.start_time))
    }

    /// Chunks belonging to a camera, oldest first. Used to build a concatenated
    /// export.
    pub async fn list_range_ordered(
        &self,
        camera_id: Uuid,
        from: DateTimeWithTimeZone,
        to: DateTimeWithTimeZone,
    ) -> Result<Vec<recording::Model>, VmsError> {
        self.list_for_camera(camera_id, from, to).await
    }

    /// Finalized chunks (with both `end_time` and `size_bytes`, so not the one
    /// being written) older than `cutoff`. This is the age-based half of the
    /// retention sweep.
    pub async fn list_older_than(
        &self,
        cutoff: DateTimeWithTimeZone,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::EndTime.is_not_null())
            .filter(recording::Column::EndTime.lte(cutoff))
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Same as [`Self::list_older_than`], scoped to one camera. Used when that
    /// camera has its own retention-days override.
    pub async fn list_older_than_for_camera(
        &self,
        camera_id: Uuid,
        cutoff: DateTimeWithTimeZone,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::CameraId.eq(camera_id))
            .filter(recording::Column::EndTime.is_not_null())
            .filter(recording::Column::EndTime.lte(cutoff))
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Finalized chunks across every camera, oldest first. This is the
    /// disk-threshold half of the retention sweep, which deletes the oldest
    /// chunks until usage drops back under the configured threshold.
    pub async fn list_oldest_finalized(
        &self,
        limit: u64,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::EndTime.is_not_null())
            .order_by(recording::Column::EndTime, Order::Asc)
            .limit(limit)
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Same as [`Self::list_oldest_finalized`], restricted to cameras whose
    /// own disk-threshold override currently makes them eligible for cleanup.
    pub async fn list_oldest_finalized_for_cameras(
        &self,
        camera_ids: &[Uuid],
        limit: u64,
    ) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::CameraId.is_in(camera_ids.iter().copied()))
            .filter(recording::Column::EndTime.is_not_null())
            .order_by(recording::Column::EndTime, Order::Asc)
            .limit(limit)
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Every row still open (`end_time IS NULL`) across all cameras. Used by the
    /// startup reconciliation sweep, which runs before any camera in this process
    /// has opened a chunk, so every such row is left over from a previous run.
    pub async fn list_open_chunks(&self) -> Result<Vec<recording::Model>, VmsError> {
        recording::Entity::find()
            .filter(recording::Column::EndTime.is_null())
            .all(&self.db)
            .await
            .map_err(db_err)
    }

    /// Backfill `end_time`/`size_bytes` on an already-fetched row. Used by the
    /// startup reconciliation sweep to heal a chunk whose file turned out to be
    /// valid even though its row was left open. Takes the row from
    /// [`Self::list_open_chunks`] instead of an id, since the caller already has
    /// it.
    pub async fn backfill_end_time(
        &self,
        row: recording::Model,
        end_time: DateTimeWithTimeZone,
        size_bytes: i64,
    ) -> Result<(), VmsError> {
        let mut active: ActiveModel = row.into();
        active.end_time = Set(Some(end_time));
        active.size_bytes = Set(Some(size_bytes));
        active.update(&self.db).await.map_err(db_err)?;
        Ok(())
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), VmsError> {
        recording::Entity::delete_by_id(id)
            .exec(&self.db)
            .await
            .map_err(db_err)?;
        Ok(())
    }
}

// -- Tests --

#[cfg(test)]
mod tests {
    use chrono::Utc;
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

    #[tokio::test]
    async fn list_open_chunks_finds_only_end_time_null_rows() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = RecordingRepo::new(db);

        let open = repo
            .open_chunk(OpenChunk {
                camera_id,
                file_path: "/rec/open.mp4".into(),
                chunk_index: 0,
                start_time: Utc::now().fixed_offset(),
                codec: None,
            })
            .await
            .unwrap();
        let closed = repo
            .open_chunk(OpenChunk {
                camera_id,
                file_path: "/rec/closed.mp4".into(),
                chunk_index: 1,
                start_time: Utc::now().fixed_offset(),
                codec: None,
            })
            .await
            .unwrap();
        repo.close_chunk_by_path(camera_id, &closed.file_path, Utc::now().fixed_offset(), 100)
            .await
            .unwrap();

        let found = repo.list_open_chunks().await.unwrap();

        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, open.id);
    }

    #[tokio::test]
    async fn earliest_start_is_the_oldest_chunk_of_that_camera() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let other = create_camera(&db).await;
        let repo = RecordingRepo::new(db);
        assert_eq!(repo.earliest_start(camera_id).await.unwrap(), None);

        let t0 = Utc::now().fixed_offset() - chrono::Duration::days(3);
        for (camera, file, start) in [
            (camera_id, "b.mp4", t0 + chrono::Duration::hours(2)),
            (camera_id, "a.mp4", t0),
            (other, "c.mp4", t0 - chrono::Duration::days(1)),
        ] {
            repo.open_chunk(OpenChunk {
                camera_id: camera,
                file_path: format!("/rec/{file}"),
                chunk_index: 0,
                start_time: start,
                codec: None,
            })
            .await
            .unwrap();
        }

        assert_eq!(repo.earliest_start(camera_id).await.unwrap(), Some(t0));
    }

    #[tokio::test]
    async fn backfill_end_time_sets_end_time_and_size_bytes() {
        let db = test_db().await;
        let camera_id = create_camera(&db).await;
        let repo = RecordingRepo::new(db);

        let row = repo
            .open_chunk(OpenChunk {
                camera_id,
                file_path: "/rec/orphaned.mp4".into(),
                chunk_index: 0,
                start_time: Utc::now().fixed_offset(),
                codec: None,
            })
            .await
            .unwrap();
        let end_time = Utc::now().fixed_offset();

        repo.backfill_end_time(row.clone(), end_time, 4096)
            .await
            .unwrap();

        let healed = repo.get(row.id).await.unwrap();
        assert_eq!(healed.end_time, Some(end_time));
        assert_eq!(healed.size_bytes, Some(4096));
    }

    fn t(secs: i64) -> DateTimeWithTimeZone {
        chrono::DateTime::from_timestamp(1_800_000_000 + secs, 0)
            .unwrap()
            .fixed_offset()
    }

    async fn chunk(repo: &RecordingRepo, camera_id: Uuid, start: i64, end: Option<i64>) {
        let row = repo
            .open_chunk(OpenChunk {
                camera_id,
                file_path: format!("/rec/{camera_id}-{start}.mp4"),
                chunk_index: 0,
                start_time: t(start),
                codec: None,
            })
            .await
            .unwrap();
        if let Some(end) = end {
            repo.backfill_end_time(row, t(end), 1).await.unwrap();
        }
    }

    #[tokio::test]
    async fn spans_for_cameras_returns_overlapping_chunks_of_the_asked_cameras() {
        let db = test_db().await;
        let a = create_camera(&db).await;
        let b = create_camera(&db).await;
        let other = create_camera(&db).await;
        let repo = RecordingRepo::new(db);

        chunk(&repo, a, 0, Some(300)).await; // ends before the window
        chunk(&repo, a, 300, Some(600)).await; // straddles `from`
        chunk(&repo, a, 600, Some(900)).await;
        chunk(&repo, a, 2000, Some(2300)).await; // starts at `to`
        chunk(&repo, b, 0, Some(100)).await; // last before, but closed before `from`
        chunk(&repo, b, 1200, None).await; // open
        chunk(&repo, other, 500, Some(800)).await;

        let spans = repo
            .spans_for_cameras(&[b, a], t(400), t(2000))
            .await
            .unwrap();
        let mut want = vec![
            (a, t(300), Some(t(600))),
            (a, t(600), Some(t(900))),
            (b, t(1200), None),
        ];
        want.sort_by_key(|&(c, s, _)| (c, s));
        assert_eq!(spans, want);
        assert!(repo
            .spans_for_cameras(&[], t(0), t(9000))
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn coverage_queries_use_the_camera_time_index() {
        use sea_orm::{ConnectionTrait, DbBackend, QueryTrait, Statement};

        let db = test_db().await;
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        for stmt in [
            spans_starting_in(&ids, t(0), t(10)).build(DbBackend::Sqlite),
            last_span_before(ids[0], t(0)).build(DbBackend::Sqlite),
        ] {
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
                    .any(|d| d.contains("idx_recordings_camera_time") && d.contains("start_time")),
                "{} -> {detail:?}",
                stmt.sql
            );
        }
    }
}
