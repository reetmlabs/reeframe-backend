use sea_orm_migration::prelude::*;

/// Sign-ins ended by a normal sign-out, kept until their refresh token would
/// have expired, so that device's tokens are refused.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table(RevokedSignIns::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(RevokedSignIns::Id)
                            .uuid()
                            .not_null()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(RevokedSignIns::UserId).uuid().not_null())
                    .col(
                        ColumnDef::new(RevokedSignIns::ExpiresAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(RevokedSignIns::Table).to_owned())
            .await
    }
}

#[derive(Iden)]
enum RevokedSignIns {
    Table,
    Id,
    UserId,
    ExpiresAt,
}
