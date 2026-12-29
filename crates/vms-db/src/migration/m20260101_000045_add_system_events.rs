use sea_orm::DbBackend;
use sea_orm_migration::prelude::*;

use super::m20260101_000001_create_cameras::Camera;
use super::m20260101_000026_create_events::Event;

/// System events share the events table: `camera_id` becomes optional (a
/// low disk is about no camera), and every event gets a severity, a message
/// and a subject (a camera or a pipeline). SQLite can't drop NOT NULL, so
/// there the table is rebuilt.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        if manager.get_database_backend() == DbBackend::Sqlite {
            return rebuild(manager, true).await;
        }
        manager
            .alter_table(
                Table::alter()
                    .table(Event::Table)
                    .modify_column(ColumnDef::new(Event::CameraId).uuid().null())
                    .to_owned(),
            )
            .await?;
        for col in new_columns(manager) {
            manager
                .alter_table(
                    Table::alter()
                        .table(Event::Table)
                        .add_column(col)
                        .to_owned(),
                )
                .await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .exec_stmt(
                Query::delete()
                    .from_table(Event::Table)
                    .and_where(Expr::col(Event::CameraId).is_null())
                    .to_owned(),
            )
            .await?;
        if manager.get_database_backend() == DbBackend::Sqlite {
            return rebuild(manager, false).await;
        }
        for col in [
            System::SubjectName,
            System::SubjectId,
            System::SubjectType,
            System::Message,
            System::Severity,
        ] {
            manager
                .alter_table(
                    Table::alter()
                        .table(Event::Table)
                        .drop_column(col)
                        .to_owned(),
                )
                .await?;
        }
        manager
            .alter_table(
                Table::alter()
                    .table(Event::Table)
                    .modify_column(ColumnDef::new(Event::CameraId).uuid().not_null())
                    .to_owned(),
            )
            .await
    }
}

fn new_columns(manager: &SchemaManager<'_>) -> Vec<ColumnDef> {
    vec![
        ColumnDef::new(System::Severity)
            .text()
            .not_null()
            .default(super::text_default(manager, "info"))
            .to_owned(),
        ColumnDef::new(System::Message).text().null().to_owned(),
        ColumnDef::new(System::SubjectType).text().null().to_owned(),
        ColumnDef::new(System::SubjectId).uuid().null().to_owned(),
        ColumnDef::new(System::SubjectName).text().null().to_owned(),
    ]
}

/// Copies the events into a new table with the columns after (`system`) or
/// before this migration, and puts it in place of the old one.
async fn rebuild(manager: &SchemaManager<'_>, system: bool) -> Result<(), DbErr> {
    let mut camera_id = ColumnDef::new(Event::CameraId);
    camera_id.uuid();
    if system {
        camera_id.null();
    } else {
        camera_id.not_null();
    }
    let mut table = Table::create();
    table
        .table(Rebuilt::Table)
        .col(ColumnDef::new(Event::Id).uuid().not_null().primary_key())
        .col(camera_id)
        .col(ColumnDef::new(Event::EventType).text().not_null())
        .col(ColumnDef::new(Event::Payload).json_binary().not_null())
        .col(
            ColumnDef::new(Event::OccurredAt)
                .timestamp_with_time_zone()
                .not_null(),
        )
        .col(
            ColumnDef::new(Event::CreatedAt)
                .timestamp_with_time_zone()
                .not_null()
                .default(Expr::current_timestamp()),
        )
        .col(
            ColumnDef::new(Ack::AcknowledgedAt)
                .timestamp_with_time_zone()
                .null(),
        )
        .col(ColumnDef::new(Ack::AcknowledgedBy).uuid().null())
        .col(ColumnDef::new(Ack::AcknowledgedByName).text().null())
        .col(ColumnDef::new(Ack::AcknowledgeNote).text().null())
        .foreign_key(
            ForeignKey::create()
                .name("fk_events_camera")
                .from(Rebuilt::Table, Event::CameraId)
                .to(Camera::Table, Camera::Id)
                .on_delete(ForeignKeyAction::Cascade),
        );
    if system {
        for col in new_columns(manager) {
            table.col(col);
        }
    }
    manager.create_table(table.to_owned()).await?;

    let copied: Vec<DynIden> = vec![
        Event::Id.into_iden(),
        Event::CameraId.into_iden(),
        Event::EventType.into_iden(),
        Event::Payload.into_iden(),
        Event::OccurredAt.into_iden(),
        Event::CreatedAt.into_iden(),
        Ack::AcknowledgedAt.into_iden(),
        Ack::AcknowledgedBy.into_iden(),
        Ack::AcknowledgedByName.into_iden(),
        Ack::AcknowledgeNote.into_iden(),
    ];
    manager
        .exec_stmt(
            Query::insert()
                .into_table(Rebuilt::Table)
                .columns(copied.clone())
                .select_from(
                    Query::select()
                        .columns(copied)
                        .from(Event::Table)
                        .to_owned(),
                )
                .map_err(|e| DbErr::Migration(e.to_string()))?
                .to_owned(),
        )
        .await?;
    manager
        .drop_table(Table::drop().table(Event::Table).to_owned())
        .await?;
    manager
        .rename_table(
            Table::rename()
                .table(Rebuilt::Table, Event::Table)
                .to_owned(),
        )
        .await?;
    manager
        .create_index(
            Index::create()
                .name("idx_events_camera_time")
                .table(Event::Table)
                .col(Event::CameraId)
                .col(Event::OccurredAt)
                .to_owned(),
        )
        .await?;
    manager
        .create_index(
            Index::create()
                .name("idx_events_time")
                .table(Event::Table)
                .col(Event::OccurredAt)
                .to_owned(),
        )
        .await
}

#[derive(Iden)]
enum Rebuilt {
    #[iden = "events_rebuilt"]
    Table,
}

#[derive(Iden)]
enum Ack {
    AcknowledgedAt,
    AcknowledgedBy,
    AcknowledgedByName,
    AcknowledgeNote,
}

#[derive(Iden)]
enum System {
    Severity,
    Message,
    SubjectType,
    SubjectId,
    SubjectName,
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, Statement};
    use sea_orm_migration::{MigrationName, MigratorTrait};

    use crate::migration::Migrator;

    #[tokio::test]
    async fn events_keep_their_rows_and_take_events_without_a_camera() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        let before = Migrator::migrations()
            .iter()
            .position(|m| m.name().contains("add_system_events"))
            .unwrap() as u32;
        Migrator::up(&db, Some(before)).await.unwrap();
        let camera = uuid::Uuid::new_v4();
        db.execute_unprepared(&format!(
            "INSERT INTO cameras (id, name, rtsp_url, extra_config) VALUES ('{camera}', 'door', 'rtsp://x', '{{}}')"
        ))
        .await
        .unwrap();
        db.execute_unprepared(&format!(
            "INSERT INTO events (id, camera_id, event_type, payload, occurred_at, acknowledge_note) \
             VALUES ('{}', '{camera}', 'motion_detected', '{{}}', '2026-12-01T00:00:00Z', 'seen')",
            uuid::Uuid::new_v4()
        ))
        .await
        .unwrap();

        Migrator::up(&db, None).await.unwrap();

        let row = db
            .query_one_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT event_type, severity, acknowledge_note FROM events",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.try_get::<String>("", "event_type").unwrap(),
            "motion_detected"
        );
        assert_eq!(row.try_get::<String>("", "severity").unwrap(), "info");
        assert_eq!(
            row.try_get::<String>("", "acknowledge_note").unwrap(),
            "seen"
        );
        db.execute_unprepared(&format!(
            "INSERT INTO events (id, event_type, payload, occurred_at, severity) \
             VALUES ('{}', 'disk_low', '{{}}', '2026-12-01T00:00:00Z', 'warning')",
            uuid::Uuid::new_v4()
        ))
        .await
        .unwrap();
        // Deleting the camera still deletes its events.
        db.execute_unprepared(&format!("DELETE FROM cameras WHERE id = '{camera}'"))
            .await
            .unwrap();
        let left = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT event_type FROM events",
            ))
            .await
            .unwrap();
        assert_eq!(left.len(), 1);

        // Undo this migration and every newer one.
        let newer = Migrator::migrations()
            .iter()
            .rev()
            .take_while(|m| m.name() != super::Migration.name())
            .count() as u32;
        Migrator::down(&db, Some(newer + 1)).await.unwrap();
        let after_down = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT id FROM events",
            ))
            .await
            .unwrap();
        assert!(after_down.is_empty());
    }
}
