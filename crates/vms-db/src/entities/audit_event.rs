use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

/// One entry of the activity log: who did what, when, from where, and how it
/// ended. `detail` never holds passwords, tokens or secrets.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[sea_orm(table_name = "audit_events")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub seq: i64,
    #[sea_orm(unique)]
    pub id: Uuid,
    pub occurred_at: DateTimeWithTimeZone,
    pub actor_id: Option<Uuid>,
    pub actor_name: Option<String>,
    pub actor_role: Option<String>,
    pub action: String,
    pub target_type: String,
    pub target_id: Option<String>,
    /// The target's name when the entry was written.
    pub target_name: Option<String>,
    /// `"success"`, `"denied"` or `"failed"`.
    pub result: String,
    pub client_addr: Option<String>,
    pub detail: Json,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
