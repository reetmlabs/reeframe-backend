//! The activity log's retention: entries older than `audit.retention_days`
//! are removed every hour, with the retention read from the settings each
//! time, so a change applies without a restart.

use std::sync::Arc;
use std::time::Duration;

use vms_core::audit::{AuditCompliance, DEFAULT_RETENTION_DAYS};
use vms_db::{AuditRepo, SettingsRepo};

const EVERY: Duration = Duration::from_secs(3600);
const SETTING: &str = "audit.retention_days";

/// The retention to apply: the stored setting, at least 1 day and at most
/// what `compliance` allows.
pub async fn retention_days(settings: &SettingsRepo, compliance: &dyn AuditCompliance) -> u32 {
    let stored = settings
        .get(SETTING)
        .await
        .ok()
        .flatten()
        .and_then(|row| serde_json::from_str::<serde_json::Value>(&row.value).ok())
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(DEFAULT_RETENTION_DAYS);
    stored.clamp(1, compliance.max_retention_days())
}

/// Removes the entries past the retention once; returns how many.
pub async fn purge_once(
    repo: &AuditRepo,
    settings: &SettingsRepo,
    compliance: &dyn AuditCompliance,
) -> Result<u64, vms_core::VmsError> {
    let days = retention_days(settings, compliance).await;
    let cutoff = chrono::Utc::now() - chrono::Duration::days(i64::from(days));
    repo.purge_older_than(cutoff.fixed_offset()).await
}

/// Runs [`purge_once`] now and then every hour, for the life of the process.
pub fn start(repo: AuditRepo, settings: SettingsRepo, compliance: Arc<dyn AuditCompliance>) {
    tokio::spawn(async move {
        let mut every = tokio::time::interval(EVERY);
        loop {
            every.tick().await;
            match purge_once(&repo, &settings, compliance.as_ref()).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(
                    removed = n,
                    "Removed activity log entries past the retention"
                ),
                Err(e) => tracing::error!(error = %e, "Cannot purge the activity log"),
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use sea_orm_migration::MigratorTrait;
    use vms_core::audit::CommunityAudit;
    use vms_core::{AuditEntry, AuditOutcome};

    use super::*;

    async fn repos() -> (AuditRepo, SettingsRepo) {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        (AuditRepo::new(db.clone()), SettingsRepo::new(db))
    }

    fn entry(age_days: i64) -> AuditEntry {
        AuditEntry {
            id: uuid::Uuid::new_v4(),
            occurred_at: chrono::Utc::now() - chrono::Duration::days(age_days),
            actor_id: None,
            actor_name: Some("alice".into()),
            actor_role: Some("admin".into()),
            client_addr: None,
            action: "camera.update".into(),
            resource_type: "camera".into(),
            resource_id: None,
            resource_name: None,
            outcome: AuditOutcome::Success,
            metadata: serde_json::json!({}),
        }
    }

    #[tokio::test]
    async fn entries_past_the_setting_go_and_the_limit_caps_it() {
        let (repo, settings) = repos().await;
        for age in [5, 40, 120] {
            repo.append(&entry(age)).await.unwrap();
        }
        assert_eq!(retention_days(&settings, &CommunityAudit).await, 90);

        settings.upsert(SETTING, 30.into(), false).await.unwrap();
        assert_eq!(
            purge_once(&repo, &settings, &CommunityAudit).await.unwrap(),
            2
        );

        // A stored value past Community's limit is capped, not obeyed.
        settings.upsert(SETTING, 400.into(), false).await.unwrap();
        assert_eq!(retention_days(&settings, &CommunityAudit).await, 90);
    }
}
