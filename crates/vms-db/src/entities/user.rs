use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, EnumIter, DeriveActiveEnum, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[sea_orm(rs_type = "String", db_type = "Text")]
#[serde(rename_all = "snake_case")]
pub enum UserRole {
    #[sea_orm(string_value = "admin")]
    Admin,
    #[sea_orm(string_value = "auditor")]
    Auditor,
    #[sea_orm(string_value = "operator")]
    Operator,
    #[sea_orm(string_value = "viewer")]
    Viewer,
}

impl UserRole {
    /// Canonical lowercase string form, used in JWT claims and permission checks.
    pub fn as_str(&self) -> &'static str {
        self.role().as_str()
    }

    /// The role and its permissions.
    pub fn role(&self) -> vms_core::rbac::Role {
        use vms_core::rbac::Role;
        match self {
            UserRole::Admin => Role::Admin,
            UserRole::Auditor => Role::Auditor,
            UserRole::Operator => Role::Operator,
            UserRole::Viewer => Role::Viewer,
        }
    }
}

impl From<vms_core::rbac::Role> for UserRole {
    fn from(role: vms_core::rbac::Role) -> Self {
        use vms_core::rbac::Role;
        match role {
            Role::Admin => UserRole::Admin,
            Role::Auditor => UserRole::Auditor,
            Role::Operator => UserRole::Operator,
            Role::Viewer => UserRole::Viewer,
        }
    }
}

#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[sea_orm(table_name = "users")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: Uuid,
    #[sea_orm(unique)]
    pub username: String,
    /// bcrypt hash. Never serialized into an API response; DTOs must not include
    /// this field.
    pub password_hash: String,
    pub role: UserRole,
    pub enabled: bool,
    /// Refresh tokens issued before this are refused. Never serialized into an
    /// API response either.
    #[serde(skip)]
    pub tokens_revoked_at: Option<DateTimeWithTimeZone>,
    pub created_at: DateTimeWithTimeZone,
    pub updated_at: DateTimeWithTimeZone,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "super::api_key::Entity")]
    ApiKey,
}

impl Related<super::api_key::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::ApiKey.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
