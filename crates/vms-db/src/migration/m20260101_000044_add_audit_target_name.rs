use sea_orm_migration::prelude::*;

use super::m20260101_000042_create_audit_events::AuditEvent;

/// The target's name as it was when the entry was written, such as a
/// camera's name, so the log reads well after a rename or delete.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(AuditEvent::Table)
                    .add_column(ColumnDef::new(TargetName::TargetName).text().null())
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(AuditEvent::Table)
                    .drop_column(TargetName::TargetName)
                    .to_owned(),
            )
            .await
    }
}

#[derive(Iden)]
enum TargetName {
    TargetName,
}
