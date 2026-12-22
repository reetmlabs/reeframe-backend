use sea_orm_migration::prelude::*;

use super::m20260101_000017_create_users::User;

/// Local users get the four fixed roles (admin, auditor, operator, viewer).
/// The column already holds text, so admins stay admins and viewers stay
/// viewers; a value written in another case is lowercased, and any other
/// value becomes viewer, the role with the least access.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .exec_stmt(
                Query::update()
                    .table(User::Table)
                    .value(
                        User::Role,
                        Func::lower(Func::cust(Alias::new("TRIM")).arg(Expr::col(User::Role))),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .exec_stmt(
                Query::update()
                    .table(User::Table)
                    .value(User::Role, "viewer")
                    .and_where(
                        Expr::col(User::Role).is_not_in(["admin", "auditor", "operator", "viewer"]),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // The two roles before this one: auditors and operators become viewers.
        manager
            .exec_stmt(
                Query::update()
                    .table(User::Table)
                    .value(User::Role, "viewer")
                    .and_where(Expr::col(User::Role).is_in(["auditor", "operator"]))
                    .to_owned(),
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, Statement};
    use sea_orm_migration::MigratorTrait;

    use crate::migration::Migrator;

    #[tokio::test]
    async fn admins_stay_admins_viewers_stay_viewers_and_other_roles_become_viewers() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let before = Migrator::migrations()
            .iter()
            .position(|m| m.name().contains("four_user_roles"))
            .unwrap() as u32;
        Migrator::up(&db, Some(before)).await.unwrap();
        for (name, role) in [
            ("a", "admin"),
            ("b", "viewer"),
            ("c", " Admin"),
            ("d", "superuser"),
        ] {
            db.execute_unprepared(&format!(
                "INSERT INTO users (id, username, password_hash, role, enabled) \
                 VALUES ('{}', '{name}', 'x', '{role}', 1)",
                uuid::Uuid::new_v4()
            ))
            .await
            .unwrap();
        }

        Migrator::up(&db, None).await.unwrap();

        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT role FROM users ORDER BY username",
            ))
            .await
            .unwrap();
        let roles: Vec<String> = rows
            .iter()
            .map(|r| r.try_get("", "role").unwrap())
            .collect();
        assert_eq!(roles, ["admin", "viewer", "admin", "viewer"]);
    }
}
