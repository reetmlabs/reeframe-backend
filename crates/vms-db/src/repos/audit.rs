//! The activity log's storage: appends, filtered pages newest first, and the
//! retention purge. Nothing else changes or removes an entry.

use sea_orm::sea_query::{Expr, ExprTrait, Func};
use sea_orm::{
    ActiveModelTrait, ActiveValue::NotSet, ActiveValue::Set, ColumnTrait, Condition,
    DatabaseConnection, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};
use uuid::Uuid;
use vms_core::{AuditEntry, AuditSink, VmsError};

use super::db_err;
use crate::entities::audit_event::{self, ActiveModel, Column};

/// The most entries one page holds.
pub const MAX_PAGE: u64 = 200;

/// Which entries to list; every field narrows the list.
#[derive(Debug, Clone, Default)]
pub struct AuditFilter {
    pub from: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub to: Option<chrono::DateTime<chrono::FixedOffset>>,
    /// A user id, or a user name as shown in the entry.
    pub user: Option<String>,
    /// Any of these actions.
    pub actions: Vec<String>,
    pub target_type: Option<String>,
    pub target_id: Option<String>,
    pub result: Option<String>,
    /// Text in the user name, action, target or client address, ignoring
    /// case; also matches actions whose label holds it.
    pub search: Option<String>,
    /// Only entries older than this cursor (a previous page's `next_cursor`).
    pub before: Option<i64>,
    /// Page size, 1 to [`MAX_PAGE`].
    pub limit: u64,
}

/// One page of entries, newest first.
#[derive(Debug, Clone)]
pub struct AuditPage {
    pub events: Vec<audit_event::Model>,
    /// Pass as `before` for the next page; `None` on the last page.
    pub next_cursor: Option<i64>,
}

#[derive(Clone)]
pub struct AuditRepo {
    db: DatabaseConnection,
}

impl AuditRepo {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    pub async fn append(&self, entry: &AuditEntry) -> Result<audit_event::Model, VmsError> {
        ActiveModel {
            seq: NotSet,
            id: Set(entry.id),
            occurred_at: Set(entry.occurred_at.fixed_offset()),
            actor_id: Set(entry.actor_id),
            actor_name: Set(entry.actor_name.clone()),
            actor_role: Set(entry.actor_role.clone()),
            action: Set(entry.action.clone()),
            target_type: Set(entry.resource_type.clone()),
            target_id: Set(entry.resource_id.clone()),
            result: Set(entry.outcome.as_str().to_owned()),
            client_addr: Set(entry.client_addr.clone()),
            detail: Set(entry.metadata.clone()),
        }
        .insert(&self.db)
        .await
        .map_err(db_err)
    }

    pub async fn list(&self, filter: &AuditFilter) -> Result<AuditPage, VmsError> {
        let limit = filter.limit.clamp(1, MAX_PAGE);
        let mut query = audit_event::Entity::find();
        if let Some(from) = filter.from {
            query = query.filter(Column::OccurredAt.gte(from));
        }
        if let Some(to) = filter.to {
            query = query.filter(Column::OccurredAt.lt(to));
        }
        if let Some(user) = &filter.user {
            query = match user.parse::<Uuid>() {
                Ok(id) => query.filter(Column::ActorId.eq(id)),
                Err(_) => query.filter(Column::ActorName.eq(user.as_str())),
            };
        }
        if !filter.actions.is_empty() {
            query = query.filter(Column::Action.is_in(filter.actions.iter().cloned()));
        }
        if let Some(t) = &filter.target_type {
            query = query.filter(Column::TargetType.eq(t.as_str()));
        }
        if let Some(t) = &filter.target_id {
            query = query.filter(Column::TargetId.eq(t.as_str()));
        }
        if let Some(r) = &filter.result {
            query = query.filter(Column::Result.eq(r.as_str()));
        }
        if let Some(text) = filter
            .search
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            query = query.filter(search(text));
        }
        if let Some(before) = filter.before {
            query = query.filter(Column::Seq.lt(before));
        }
        let mut events = query
            .order_by_desc(Column::Seq)
            .limit(limit + 1)
            .all(&self.db)
            .await
            .map_err(db_err)?;
        let next_cursor = if events.len() as u64 > limit {
            events.truncate(limit as usize);
            events.last().map(|e| e.seq)
        } else {
            None
        };
        Ok(AuditPage {
            events,
            next_cursor,
        })
    }

    /// Removes entries older than `cutoff`; returns how many.
    pub async fn purge_older_than(
        &self,
        cutoff: chrono::DateTime<chrono::FixedOffset>,
    ) -> Result<u64, VmsError> {
        audit_event::Entity::delete_many()
            .filter(Column::OccurredAt.lt(cutoff))
            .exec(&self.db)
            .await
            .map(|r| r.rows_affected)
            .map_err(db_err)
    }
}

/// `text` in any searched column, ignoring case, or an action whose label
/// holds it.
fn search(text: &str) -> Condition {
    let pattern = format!("%{}%", text.to_lowercase());
    let mut any = Condition::any();
    for col in [
        Column::ActorName,
        Column::Action,
        Column::TargetType,
        Column::TargetId,
        Column::ClientAddr,
    ] {
        any = any.add(Expr::expr(Func::lower(Expr::col(col))).like(pattern.clone()));
    }
    let needle = text.to_lowercase();
    let labelled: Vec<&str> = vms_core::audit::ACTIONS
        .iter()
        .filter(|a| a.label.to_lowercase().contains(&needle))
        .map(|a| a.name)
        .collect();
    if !labelled.is_empty() {
        any = any.add(Column::Action.is_in(labelled));
    }
    any
}

#[async_trait::async_trait]
impl AuditSink for AuditRepo {
    async fn record(&self, entry: AuditEntry) -> Result<(), VmsError> {
        self.append(&entry).await.map(|_| ())
    }

    fn sink_name(&self) -> &'static str {
        "database"
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};
    use sea_orm_migration::MigratorTrait;
    use vms_core::AuditOutcome;

    use super::*;
    use crate::migration::Migrator;

    async fn repo() -> AuditRepo {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        AuditRepo::new(db)
    }

    fn entry(action: &str, user: &str, outcome: AuditOutcome, age_days: i64) -> AuditEntry {
        AuditEntry {
            id: Uuid::new_v4(),
            occurred_at: Utc::now() - Duration::days(age_days),
            actor_id: None,
            actor_name: Some(user.into()),
            actor_role: Some("admin".into()),
            client_addr: Some("192.168.1.20".into()),
            action: action.into(),
            resource_type: "camera".into(),
            resource_id: Some("cam-1".into()),
            outcome,
            metadata: serde_json::json!({}),
        }
    }

    fn filter() -> AuditFilter {
        AuditFilter {
            limit: 50,
            ..AuditFilter::default()
        }
    }

    #[tokio::test]
    async fn entries_page_newest_first_with_a_cursor() {
        let repo = repo().await;
        for i in 0..5 {
            repo.append(&entry(&format!("a.{i}"), "alice", AuditOutcome::Success, 0))
                .await
                .unwrap();
        }
        let first = repo
            .list(&AuditFilter {
                limit: 2,
                ..filter()
            })
            .await
            .unwrap();
        let names: Vec<_> = first.events.iter().map(|e| e.action.as_str()).collect();
        assert_eq!(names, ["a.4", "a.3"]);
        let second = repo
            .list(&AuditFilter {
                limit: 2,
                before: first.next_cursor,
                ..filter()
            })
            .await
            .unwrap();
        let names: Vec<_> = second.events.iter().map(|e| e.action.as_str()).collect();
        assert_eq!(names, ["a.2", "a.1"]);
        let last = repo
            .list(&AuditFilter {
                limit: 2,
                before: second.next_cursor,
                ..filter()
            })
            .await
            .unwrap();
        assert_eq!(last.events.len(), 1);
        assert_eq!(last.next_cursor, None);
    }

    #[tokio::test]
    async fn filters_and_search_narrow_the_list() {
        let repo = repo().await;
        repo.append(&entry("camera.update", "alice", AuditOutcome::Success, 0))
            .await
            .unwrap();
        repo.append(&entry("auth.sign_in", "Bob", AuditOutcome::Denied, 0))
            .await
            .unwrap();
        repo.append(&entry("camera.delete", "alice", AuditOutcome::Success, 3))
            .await
            .unwrap();
        let count = |f: AuditFilter| {
            let repo = repo.clone();
            async move { repo.list(&f).await.unwrap().events.len() }
        };
        assert_eq!(
            count(AuditFilter {
                user: Some("alice".into()),
                ..filter()
            })
            .await,
            2
        );
        assert_eq!(
            count(AuditFilter {
                result: Some("denied".into()),
                ..filter()
            })
            .await,
            1
        );
        assert_eq!(
            count(AuditFilter {
                actions: vec!["camera.update".into(), "camera.delete".into()],
                ..filter()
            })
            .await,
            2
        );
        assert_eq!(
            count(AuditFilter {
                from: Some((Utc::now() - Duration::days(1)).fixed_offset()),
                ..filter()
            })
            .await,
            2
        );
        assert_eq!(
            count(AuditFilter {
                search: Some("BOB".into()),
                ..filter()
            })
            .await,
            1
        );
        // "Signed in" is the label of auth.sign_in.
        assert_eq!(
            count(AuditFilter {
                search: Some("signed".into()),
                ..filter()
            })
            .await,
            1
        );
        assert_eq!(
            count(AuditFilter {
                search: Some("192.168".into()),
                ..filter()
            })
            .await,
            3
        );
    }

    #[tokio::test]
    async fn the_purge_removes_only_entries_past_the_retention() {
        let repo = repo().await;
        repo.append(&entry("old", "alice", AuditOutcome::Success, 100))
            .await
            .unwrap();
        repo.append(&entry("new", "alice", AuditOutcome::Success, 10))
            .await
            .unwrap();
        let removed = repo
            .purge_older_than((Utc::now() - Duration::days(90)).fixed_offset())
            .await
            .unwrap();
        assert_eq!(removed, 1);
        let left = repo.list(&filter()).await.unwrap();
        assert_eq!(left.events.len(), 1);
        assert_eq!(left.events[0].action, "new");
    }
}
