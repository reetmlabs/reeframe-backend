use sea_orm_migration::prelude::*;

/// `camera_groups`: the group names a camera is in, as a JSON array (`groups`
/// is a reserved word in MySQL). `stream_facts`: the codec and picture size
/// last seen on the main and sub stream.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(Cameras::Table)
                    .add_column(
                        ColumnDef::new(Cameras::CameraGroups)
                            .json()
                            .not_null()
                            .default(super::text_default(manager, "[]")),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table(Cameras::Table)
                    .add_column(ColumnDef::new(Cameras::StreamFacts).json().null())
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for col in [Cameras::StreamFacts, Cameras::CameraGroups] {
            manager
                .alter_table(
                    Table::alter()
                        .table(Cameras::Table)
                        .drop_column(col)
                        .to_owned(),
                )
                .await?;
        }
        Ok(())
    }
}

#[derive(Iden)]
enum Cameras {
    Table,
    CameraGroups,
    StreamFacts,
}
