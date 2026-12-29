use sea_orm_migration::prelude::*;

/// The activity log. Append-only from the API's point of view: entries are
/// only added, and only removed by the retention purge. `seq` orders them
/// and pages through them.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table(AuditEvent::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(AuditEvent::Seq)
                            .big_integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(
                        ColumnDef::new(AuditEvent::Id)
                            .uuid()
                            .not_null()
                            .unique_key(),
                    )
                    .col(
                        ColumnDef::new(AuditEvent::OccurredAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(ColumnDef::new(AuditEvent::ActorId).uuid().null())
                    .col(ColumnDef::new(AuditEvent::ActorName).text().null())
                    .col(ColumnDef::new(AuditEvent::ActorRole).text().null())
                    .col(
                        super::indexed_text(manager, &mut ColumnDef::new(AuditEvent::Action))
                            .not_null(),
                    )
                    .col(ColumnDef::new(AuditEvent::TargetType).text().not_null())
                    .col(ColumnDef::new(AuditEvent::TargetId).text().null())
                    .col(ColumnDef::new(AuditEvent::Result).text().not_null())
                    .col(ColumnDef::new(AuditEvent::ClientAddr).text().null())
                    .col(ColumnDef::new(AuditEvent::Detail).json().not_null())
                    .to_owned(),
            )
            .await?;
        for (name, col) in [
            ("idx_audit_events_occurred_at", AuditEvent::OccurredAt),
            ("idx_audit_events_action", AuditEvent::Action),
            ("idx_audit_events_actor_id", AuditEvent::ActorId),
        ] {
            manager
                .create_index(
                    Index::create()
                        .name(name)
                        .table(AuditEvent::Table)
                        .col(col)
                        .to_owned(),
                )
                .await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(AuditEvent::Table).to_owned())
            .await
    }
}

#[derive(Iden, Clone, Copy)]
pub enum AuditEvent {
    #[iden = "audit_events"]
    Table,
    Seq,
    Id,
    OccurredAt,
    ActorId,
    ActorName,
    ActorRole,
    Action,
    TargetType,
    TargetId,
    Result,
    ClientAddr,
    Detail,
}
