use sea_orm_migration::prelude::*;

use super::m20260101_000026_create_events::Event;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // SQLite takes one column per ALTER TABLE.
        for col in [
            ColumnDef::new(Ack::AcknowledgedAt)
                .timestamp_with_time_zone()
                .null()
                .to_owned(),
            ColumnDef::new(Ack::AcknowledgedBy).uuid().null().to_owned(),
            ColumnDef::new(Ack::AcknowledgedByName)
                .text()
                .null()
                .to_owned(),
            ColumnDef::new(Ack::AcknowledgeNote)
                .text()
                .null()
                .to_owned(),
        ] {
            manager
                .alter_table(
                    Table::alter()
                        .table(Event::Table)
                        .add_column(col)
                        .to_owned(),
                )
                .await?;
        }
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

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_index(
                Index::drop()
                    .name("idx_events_time")
                    .table(Event::Table)
                    .to_owned(),
            )
            .await?;
        for col in [
            Ack::AcknowledgeNote,
            Ack::AcknowledgedByName,
            Ack::AcknowledgedBy,
            Ack::AcknowledgedAt,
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
        Ok(())
    }
}

#[derive(Iden)]
enum Ack {
    AcknowledgedAt,
    AcknowledgedBy,
    AcknowledgedByName,
    AcknowledgeNote,
}
