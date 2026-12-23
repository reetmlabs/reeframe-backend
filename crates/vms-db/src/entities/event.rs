use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

/// A recorded motion/tamper/trigger occurrence for one camera, the persisted
/// history of what otherwise only flows transiently over the `EventBus`, or
/// a system event (`vms_core::system_event`). `event_type` is free text,
/// mirroring `Event::event_type` in `vms-core`.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[sea_orm(table_name = "events")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    /// `None` for system events about no camera.
    pub camera_id: Option<Uuid>,
    pub event_type: String,
    pub payload: Json,
    pub occurred_at: DateTimeWithTimeZone,
    pub created_at: DateTimeWithTimeZone,
    /// Set once, when a user acknowledges the event.
    pub acknowledged_at: Option<DateTimeWithTimeZone>,
    pub acknowledged_by: Option<Uuid>,
    /// The user's name when they acknowledged it.
    pub acknowledged_by_name: Option<String>,
    pub acknowledge_note: Option<String>,
    /// `info`, `warning` or `error`.
    pub severity: String,
    /// A line for people; set on system events.
    pub message: Option<String>,
    /// `camera` or `pipeline`, with its id and name when the event was raised.
    pub subject_type: Option<String>,
    pub subject_id: Option<Uuid>,
    pub subject_name: Option<String>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::camera::Entity",
        from = "Column::CameraId",
        to = "super::camera::Column::Id"
    )]
    Camera,
}

impl Related<super::camera::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Camera.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
