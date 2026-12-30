use sea_orm::{
    ActiveModelTrait, ActiveValue::Set, ColumnTrait, DatabaseConnection, EntityTrait, ModelTrait,
    PaginatorTrait, QueryFilter, TransactionTrait,
};
use uuid::Uuid;
use vms_core::VmsError;

use super::{db_err, now};
use crate::entities::revoked_sign_in;
use crate::entities::user::{self, ActiveModel, UserRole};

/// bcrypt work factor.
const BCRYPT_COST: u32 = 12;

// -- Input types --

pub struct CreateUser {
    pub username: String,
    /// Plaintext; hashed with bcrypt before storage.
    pub password: String,
    pub role: UserRole,
}

pub struct UpdateUser {
    pub username: Option<String>,
    /// Plaintext; hashed with bcrypt before storage, if supplied.
    pub password: Option<String>,
    pub role: Option<UserRole>,
    pub enabled: Option<bool>,
}

// -- Repository --

#[derive(Clone)]
pub struct UserRepo {
    db: DatabaseConnection,
}

impl UserRepo {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    pub async fn create(&self, input: CreateUser) -> Result<user::Model, VmsError> {
        let password_hash = hash_password(&input.password)?;
        let ts = now();
        ActiveModel {
            id: Set(Uuid::new_v4()),
            username: Set(input.username),
            password_hash: Set(password_hash),
            role: Set(input.role),
            enabled: Set(true),
            tokens_revoked_at: Set(None),
            created_at: Set(ts),
            updated_at: Set(ts),
        }
        .insert(&self.db)
        .await
        .map_err(db_err)
    }

    /// Creates `input` only while no user exists, counting and inserting in
    /// one transaction. `None` when a user exists already.
    pub async fn create_first(&self, input: CreateUser) -> Result<Option<user::Model>, VmsError> {
        let password_hash = hash_password(&input.password)?;
        let txn = self.db.begin().await.map_err(db_err)?;
        if user::Entity::find().count(&txn).await.map_err(db_err)? > 0 {
            return Ok(None);
        }
        let ts = now();
        let created = ActiveModel {
            id: Set(Uuid::new_v4()),
            username: Set(input.username),
            password_hash: Set(password_hash),
            role: Set(input.role),
            enabled: Set(true),
            tokens_revoked_at: Set(None),
            created_at: Set(ts),
            updated_at: Set(ts),
        }
        .insert(&txn)
        .await
        .map_err(db_err)?;
        txn.commit().await.map_err(db_err)?;
        Ok(Some(created))
    }

    pub async fn get(&self, id: Uuid) -> Result<Option<user::Model>, VmsError> {
        user::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    pub async fn get_by_username(&self, username: &str) -> Result<Option<user::Model>, VmsError> {
        user::Entity::find()
            .filter(user::Column::Username.eq(username))
            .one(&self.db)
            .await
            .map_err(db_err)
    }

    pub async fn list(&self) -> Result<Vec<user::Model>, VmsError> {
        user::Entity::find().all(&self.db).await.map_err(db_err)
    }

    /// Total number of users. Used by `POST /auth/setup` to refuse creating
    /// a second first-run admin once one already exists.
    pub async fn count(&self) -> Result<u64, VmsError> {
        user::Entity::find().count(&self.db).await.map_err(db_err)
    }

    pub async fn update(&self, id: Uuid, input: UpdateUser) -> Result<user::Model, VmsError> {
        let u = user::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or(VmsError::UserNotFound(id))?;

        let is_enabled_admin = u.role == UserRole::Admin && u.enabled;
        let would_lose_admin_status = input.enabled == Some(false)
            || matches!(&input.role, Some(role) if *role != UserRole::Admin);
        if is_enabled_admin && would_lose_admin_status {
            self.ensure_not_last_enabled_admin().await?;
        }

        // A new password, another role or a disabled account ends every session.
        let revokes = input.password.is_some()
            || input.role.as_ref().is_some_and(|r| *r != u.role)
            || input.enabled == Some(false);
        let mut active: ActiveModel = u.into();
        if revokes {
            active.tokens_revoked_at = Set(Some(now()));
        }

        if let Some(v) = input.username {
            active.username = Set(v);
        }
        if let Some(password) = input.password {
            active.password_hash = Set(hash_password(&password)?);
        }
        if let Some(v) = input.role {
            active.role = Set(v);
        }
        if let Some(v) = input.enabled {
            active.enabled = Set(v);
        }

        active.updated_at = Set(now());
        active.update(&self.db).await.map_err(db_err)
    }

    /// Ends every session of user `id`: refresh tokens issued until now are
    /// refused. A user that doesn't exist (a Coordinator user) is ignored.
    pub async fn revoke_tokens(&self, id: Uuid) -> Result<(), VmsError> {
        if let Some(u) = self.get(id).await? {
            let mut active: ActiveModel = u.into();
            active.tokens_revoked_at = Set(Some(now()));
            active.update(&self.db).await.map_err(db_err)?;
        }
        Ok(())
    }

    /// Ends one sign-in of `user_id`: tokens carrying `sign_in` are refused
    /// until `expires_at`. Rows past their expiry are dropped meanwhile.
    pub async fn revoke_sign_in(
        &self,
        sign_in: Uuid,
        user_id: Uuid,
        expires_at: chrono::DateTime<chrono::FixedOffset>,
    ) -> Result<(), VmsError> {
        revoked_sign_in::Entity::delete_many()
            .filter(revoked_sign_in::Column::ExpiresAt.lt(now()))
            .exec(&self.db)
            .await
            .map_err(db_err)?;
        if revoked_sign_in::Entity::find_by_id(sign_in)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .is_none()
        {
            revoked_sign_in::ActiveModel {
                id: Set(sign_in),
                user_id: Set(user_id),
                expires_at: Set(expires_at),
            }
            .insert(&self.db)
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    /// Whether `sign_in` was ended by signing out.
    pub async fn is_sign_in_revoked(&self, sign_in: Uuid) -> Result<bool, VmsError> {
        Ok(revoked_sign_in::Entity::find_by_id(sign_in)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .is_some())
    }

    pub async fn delete(&self, id: Uuid) -> Result<(), VmsError> {
        let u = user::Entity::find_by_id(id)
            .one(&self.db)
            .await
            .map_err(db_err)?
            .ok_or(VmsError::UserNotFound(id))?;
        if u.role == UserRole::Admin && u.enabled {
            self.ensure_not_last_enabled_admin().await?;
        }
        u.delete(&self.db).await.map_err(db_err)?;
        Ok(())
    }

    /// Enforces the local break-glass guarantee: at least one enabled local admin
    /// must always exist, so direct local/offline access keeps working.
    /// [`Self::update`] and [`Self::delete`] call this before any change that
    /// would take the last enabled admin away. It lives here instead of in a
    /// route handler so no caller can bypass it.
    async fn ensure_not_last_enabled_admin(&self) -> Result<(), VmsError> {
        let enabled_admins = user::Entity::find()
            .filter(user::Column::Role.eq(UserRole::Admin))
            .filter(user::Column::Enabled.eq(true))
            .count(&self.db)
            .await
            .map_err(db_err)?;
        if enabled_admins <= 1 {
            return Err(VmsError::Conflict(
                "cannot delete or disable the last remaining local admin".into(),
            ));
        }
        Ok(())
    }
}

// -- Password hashing --

fn hash_password(password: &str) -> Result<String, VmsError> {
    bcrypt::hash(password, BCRYPT_COST).map_err(|e| VmsError::Encryption(format!("bcrypt: {e}")))
}

/// A bcrypt hash of a random value, verified against for unknown users so a
/// sign-in takes as long whether the user exists or not.
pub fn dummy_password_hash() -> &'static str {
    static HASH: std::sync::LazyLock<String> =
        std::sync::LazyLock::new(|| hash_password(&Uuid::new_v4().to_string()).unwrap_or_default());
    &HASH
}

/// Verify a plaintext password against a bcrypt hash.
///
/// Returns `false` instead of an error for a malformed hash as well as a
/// mismatch. Callers (login handlers) should reject the attempt either way,
/// without telling "bad password" apart from "corrupt hash" in the response.
pub fn verify_password(password: &str, hash: &str) -> bool {
    bcrypt::verify(password, hash).unwrap_or(false)
}

// -- Tests --

#[cfg(test)]
mod tests {
    use sea_orm_migration::MigratorTrait;

    use super::*;
    use crate::migration::Migrator;

    #[test]
    fn verify_password_accepts_matching_password() {
        let hash = hash_password("correct horse battery staple").unwrap();
        assert!(verify_password("correct horse battery staple", &hash));
    }

    #[test]
    fn verify_password_rejects_wrong_password() {
        let hash = hash_password("correct horse battery staple").unwrap();
        assert!(!verify_password("wrong password", &hash));
    }

    #[test]
    fn verify_password_rejects_malformed_hash_instead_of_panicking() {
        assert!(!verify_password("anything", "not-a-bcrypt-hash"));
    }

    // -- Local-admin guarantee --

    async fn test_repo() -> UserRepo {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        UserRepo::new(db)
    }

    async fn create_admin(repo: &UserRepo, username: &str) -> user::Model {
        repo.create(CreateUser {
            username: username.into(),
            password: "irrelevant-password".into(),
            role: UserRole::Admin,
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_password_or_role_change_and_disabling_end_sessions_but_a_rename_does_not() {
        let repo = test_repo().await;
        let admin = create_admin(&repo, "admin").await;
        create_admin(&repo, "second").await;
        assert!(admin.tokens_revoked_at.is_none());
        let change = |username: Option<&str>, password: Option<&str>, role, enabled| UpdateUser {
            username: username.map(Into::into),
            password: password.map(Into::into),
            role,
            enabled,
        };

        let renamed = repo
            .update(admin.id, change(Some("root"), None, None, None))
            .await
            .unwrap();
        assert!(renamed.tokens_revoked_at.is_none());
        let same_role = repo
            .update(admin.id, change(None, None, Some(UserRole::Admin), None))
            .await
            .unwrap();
        assert!(same_role.tokens_revoked_at.is_none());

        for update in [
            change(None, Some("a new password"), None, None),
            change(None, None, Some(UserRole::Viewer), None),
            change(None, None, None, Some(false)),
        ] {
            let before = repo.get(admin.id).await.unwrap().unwrap().tokens_revoked_at;
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let after = repo
                .update(admin.id, update)
                .await
                .unwrap()
                .tokens_revoked_at;
            assert!(after.is_some() && after > before);
        }

        let viewer = create_admin(&repo, "third").await;
        repo.revoke_tokens(viewer.id).await.unwrap();
        assert!(repo
            .get(viewer.id)
            .await
            .unwrap()
            .unwrap()
            .tokens_revoked_at
            .is_some());
        repo.revoke_tokens(Uuid::new_v4()).await.unwrap();
    }

    #[tokio::test]
    async fn a_revoked_sign_in_is_kept_until_it_expires() {
        let repo = test_repo().await;
        let user = Uuid::new_v4();
        let (ended, other, old) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let later = now() + chrono::Duration::days(30);
        repo.revoke_sign_in(old, user, now() - chrono::Duration::seconds(1))
            .await
            .unwrap();
        repo.revoke_sign_in(ended, user, later).await.unwrap();
        repo.revoke_sign_in(ended, user, later).await.unwrap();
        assert!(repo.is_sign_in_revoked(ended).await.unwrap());
        assert!(!repo.is_sign_in_revoked(other).await.unwrap());
        assert!(
            !repo.is_sign_in_revoked(old).await.unwrap(),
            "expired rows go"
        );
    }

    #[tokio::test]
    async fn only_the_first_user_is_created_by_create_first() {
        let repo = test_repo().await;
        let input = |name: &str| CreateUser {
            username: name.into(),
            password: "long enough".into(),
            role: UserRole::Admin,
        };
        assert!(repo.create_first(input("first")).await.unwrap().is_some());
        assert!(repo.create_first(input("second")).await.unwrap().is_none());
        assert_eq!(repo.count().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn deleting_the_sole_remaining_admin_is_rejected() {
        let repo = test_repo().await;
        let admin = create_admin(&repo, "admin").await;

        let result = repo.delete(admin.id).await;

        assert!(matches!(result, Err(VmsError::Conflict(_))));
        assert!(repo.get(admin.id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn disabling_the_sole_remaining_admin_is_rejected() {
        let repo = test_repo().await;
        let admin = create_admin(&repo, "admin").await;

        let result = repo
            .update(
                admin.id,
                UpdateUser {
                    username: None,
                    password: None,
                    role: None,
                    enabled: Some(false),
                },
            )
            .await;

        assert!(matches!(result, Err(VmsError::Conflict(_))));
        assert!(repo.get(admin.id).await.unwrap().unwrap().enabled);
    }

    #[tokio::test]
    async fn demoting_the_sole_remaining_admin_to_viewer_is_rejected() {
        let repo = test_repo().await;
        let admin = create_admin(&repo, "admin").await;

        let result = repo
            .update(
                admin.id,
                UpdateUser {
                    username: None,
                    password: None,
                    role: Some(UserRole::Viewer),
                    enabled: None,
                },
            )
            .await;

        assert!(matches!(result, Err(VmsError::Conflict(_))));
        assert_eq!(
            repo.get(admin.id).await.unwrap().unwrap().role,
            UserRole::Admin
        );
    }

    #[tokio::test]
    async fn deleting_an_admin_succeeds_when_another_enabled_admin_remains() {
        let repo = test_repo().await;
        let first = create_admin(&repo, "admin-1").await;
        let _second = create_admin(&repo, "admin-2").await;

        repo.delete(first.id).await.unwrap();

        assert!(repo.get(first.id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn deleting_an_already_disabled_admin_is_never_blocked() {
        let repo = test_repo().await;
        let _first = create_admin(&repo, "admin-1").await;
        let second = create_admin(&repo, "admin-2").await;
        repo.update(
            second.id,
            UpdateUser {
                username: None,
                password: None,
                role: None,
                enabled: Some(false),
            },
        )
        .await
        .unwrap();

        // `second` is disabled and no longer counts toward the floor, so
        // deleting it must not be blocked even though `first` is the only
        // *enabled* admin left.
        repo.delete(second.id).await.unwrap();

        assert!(repo.get(second.id).await.unwrap().is_none());
    }
}
