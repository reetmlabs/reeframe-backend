use sea_orm_migration::prelude::*;

/// Drops stored values of `auth.mode`, `api.bind`, `rtsp.bind` and
/// `log_level`, which are now read only from the config file and environment.
#[derive(DeriveMigrationName)]
pub struct Migration;

const KEYS: [&str; 4] = ["auth.mode", "api.bind", "rtsp.bind", "log_level"];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .exec_stmt(
                Query::delete()
                    .from_table(Settings::Table)
                    .and_where(Expr::col(Settings::Key).is_in(KEYS))
                    .to_owned(),
            )
            .await
    }

    // The dropped values are not restored; an older version seeds them again
    // from its config on start.
    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

#[derive(Iden)]
enum Settings {
    Table,
    Key,
}

#[cfg(test)]
mod tests {
    use sea_orm::Database;

    use super::*;
    use crate::{Migrator, SettingsRepo};

    #[tokio::test]
    async fn drops_only_the_startup_only_rows() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, Some(46)).await.unwrap();
        let repo = SettingsRepo::new(db.clone());
        for key in ["api.bind", "log_level", "recordings.retention_days"] {
            repo.upsert(key, serde_json::json!("x"), false)
                .await
                .unwrap();
        }
        Migrator::up(&db, None).await.unwrap();
        let keys: Vec<String> = repo
            .get_all()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.key)
            .collect();
        assert_eq!(keys, ["recordings.retention_days"]);
    }
}
