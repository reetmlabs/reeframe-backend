//! The secret that signs local login tokens. A configured one (config file
//! or environment) wins; otherwise the daemon keeps a generated one in a file
//! only the service user can read. It is never stored in the database.

use std::path::Path;

use base64::Engine;
use rand::RngCore;
use vms_db::SettingsRepo;

use crate::private_file;

/// The generated secret's file, in the data directory.
pub const FILE: &str = "jwt-secret";

/// The shortest secret accepted, in bytes.
pub const MIN_LEN: usize = 32;

/// Where the database kept the secret before 0.3.0.
const LEGACY_SETTING: &str = "auth.jwt_secret";

/// Refuses a secret shorter than [`MIN_LEN`] bytes.
pub fn check(secret: &str) -> Result<(), String> {
    if secret.len() < MIN_LEN {
        return Err(format!(
            "the JWT secret must be at least {MIN_LEN} bytes; generate one with: openssl rand -base64 32"
        ));
    }
    Ok(())
}

/// Writes `secret` to `file` with mode 0600.
pub fn store(file: &Path, secret: &str) -> anyhow::Result<()> {
    private_file::write(file, format!("{secret}\n").as_bytes())
}

/// The secret to sign with: `configured` if set, else the one in `file`,
/// else one moved there from the database, else a new one. Any copy in the
/// database is deleted.
pub async fn resolve(
    configured: &str,
    file: &Path,
    settings: &SettingsRepo,
) -> anyhow::Result<String> {
    let legacy = settings
        .get(LEGACY_SETTING)
        .await?
        .and_then(|row| serde_json::from_str::<String>(&row.value).ok());
    let secret = if !configured.is_empty() {
        check(configured).map_err(|e| anyhow::anyhow!("auth.jwt_secret: {e}"))?;
        configured.to_string()
    } else if let Some(stored) = private_file::read(file)? {
        let stored = String::from_utf8_lossy(&stored).trim().to_string();
        check(&stored).map_err(|e| anyhow::anyhow!("{}: {e}", file.display()))?;
        stored
    } else if let Some(legacy) = legacy.filter(|s| check(s).is_ok()) {
        // Keeps sessions signed with a secret set through the API before 0.3.0.
        store(file, &legacy)?;
        tracing::info!(file = %file.display(), "Moved the JWT secret out of the database");
        legacy
    } else {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let secret = base64::engine::general_purpose::STANDARD.encode(bytes);
        store(file, &secret)?;
        tracing::info!(file = %file.display(), "Generated a JWT secret");
        secret
    };
    settings.delete(LEGACY_SETTING).await?;
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm_migration::MigratorTrait;

    async fn settings() -> SettingsRepo {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        SettingsRepo::new(db)
    }

    const STRONG: &str = "0123456789abcdef0123456789abcdef";

    #[tokio::test]
    async fn without_a_configured_secret_one_is_generated_once_and_kept() {
        let dir = private_file::scratch_dir("vms-jwt");
        let file = dir.join(FILE);
        let repo = settings().await;
        let first = resolve("", &file, &repo).await.unwrap();
        assert!(first.len() >= MIN_LEN);
        assert_eq!(resolve("", &file, &repo).await.unwrap(), first);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn the_configured_secret_wins_and_the_database_copy_is_deleted() {
        let dir = private_file::scratch_dir("vms-jwt");
        let file = dir.join(FILE);
        let repo = settings().await;
        repo.upsert(
            LEGACY_SETTING,
            "old-secret-from-the-database-xxxxx".into(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(resolve(STRONG, &file, &repo).await.unwrap(), STRONG);
        assert!(repo.get(LEGACY_SETTING).await.unwrap().is_none());
        assert!(!file.exists());
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn a_strong_database_secret_moves_to_the_file() {
        let dir = private_file::scratch_dir("vms-jwt");
        let file = dir.join(FILE);
        let repo = settings().await;
        repo.upsert(LEGACY_SETTING, STRONG.into(), false)
            .await
            .unwrap();
        assert_eq!(resolve("", &file, &repo).await.unwrap(), STRONG);
        assert!(repo.get(LEGACY_SETTING).await.unwrap().is_none());
        assert_eq!(std::fs::read_to_string(&file).unwrap().trim(), STRONG);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn a_weak_secret_is_refused() {
        let dir = private_file::scratch_dir("vms-jwt");
        let repo = settings().await;
        assert!(resolve("short", &dir.join(FILE), &repo).await.is_err());
        assert!(check(STRONG).is_ok());
        std::fs::remove_dir_all(dir).ok();
    }
}
