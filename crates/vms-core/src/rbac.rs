//! The four fixed roles and what each may do.
//!
//! A role maps to a fixed set of [`Permission`]s; nothing is stored per user
//! but the role. `GET /auth/me` returns the permissions, so the desktop app
//! never hardcodes what a role can do. Custom roles are a Pro feature.

use serde::{Deserialize, Serialize};

/// A user's role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Everything, including users and system settings.
    Admin,
    /// Reads everything, including the activity log; changes nothing.
    Auditor,
    /// Live, playback, export, acknowledging events and running pipelines.
    Operator,
    /// Live and playback only.
    Viewer,
}

/// One thing a role may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub enum Permission {
    #[serde(rename = "cameras.read")]
    CamerasRead,
    /// Camera add, edit and delete, recording start and stop, retention,
    /// discovery.
    #[serde(rename = "cameras.write")]
    CamerasWrite,
    /// Live view: restream start and stop, restream credentials.
    #[serde(rename = "live.view")]
    LiveView,
    /// Recordings, playback, thumbnails and clip streams.
    #[serde(rename = "recordings.read")]
    RecordingsRead,
    #[serde(rename = "recordings.export")]
    RecordingsExport,
    #[serde(rename = "events.read")]
    EventsRead,
    #[serde(rename = "events.acknowledge")]
    EventsAcknowledge,
    #[serde(rename = "pipelines.read")]
    PipelinesRead,
    #[serde(rename = "pipelines.write")]
    PipelinesWrite,
    #[serde(rename = "pipelines.run")]
    PipelinesRun,
    #[serde(rename = "sources.read")]
    SourcesRead,
    #[serde(rename = "sources.write")]
    SourcesWrite,
    #[serde(rename = "destinations.read")]
    DestinationsRead,
    #[serde(rename = "destinations.write")]
    DestinationsWrite,
    #[serde(rename = "contacts.read")]
    ContactsRead,
    #[serde(rename = "contacts.write")]
    ContactsWrite,
    /// Tile profiles (live wall layouts).
    #[serde(rename = "layouts.read")]
    LayoutsRead,
    #[serde(rename = "layouts.write")]
    LayoutsWrite,
    #[serde(rename = "settings.read")]
    SettingsRead,
    #[serde(rename = "settings.write")]
    SettingsWrite,
    #[serde(rename = "users.read")]
    UsersRead,
    #[serde(rename = "users.manage")]
    UsersManage,
    /// The activity log.
    #[serde(rename = "audit.read")]
    AuditRead,
    /// System health and the daemon's recent log.
    #[serde(rename = "health.read")]
    HealthRead,
    /// Moving PTZ cameras.
    #[serde(rename = "ptz.control")]
    PtzControl,
    /// Talk-back to cameras in WebRTC sessions.
    #[serde(rename = "talk")]
    Talk,
}

use Permission::*;

const VIEWER: &[Permission] = &[
    CamerasRead,
    LiveView,
    RecordingsRead,
    EventsRead,
    LayoutsRead,
];

const OPERATOR: &[Permission] = &[
    CamerasRead,
    LiveView,
    RecordingsRead,
    EventsRead,
    LayoutsRead,
    RecordingsExport,
    EventsAcknowledge,
    PipelinesRead,
    PipelinesRun,
    SourcesRead,
    DestinationsRead,
    ContactsRead,
    HealthRead,
    PtzControl,
    Talk,
];

const AUDITOR: &[Permission] = &[
    CamerasRead,
    LiveView,
    RecordingsRead,
    EventsRead,
    LayoutsRead,
    PipelinesRead,
    SourcesRead,
    DestinationsRead,
    ContactsRead,
    SettingsRead,
    UsersRead,
    AuditRead,
    HealthRead,
];

const ADMIN: &[Permission] = &[
    CamerasRead,
    CamerasWrite,
    LiveView,
    RecordingsRead,
    RecordingsExport,
    EventsRead,
    EventsAcknowledge,
    PipelinesRead,
    PipelinesWrite,
    PipelinesRun,
    SourcesRead,
    SourcesWrite,
    DestinationsRead,
    DestinationsWrite,
    ContactsRead,
    ContactsWrite,
    LayoutsRead,
    LayoutsWrite,
    SettingsRead,
    SettingsWrite,
    UsersRead,
    UsersManage,
    AuditRead,
    HealthRead,
    PtzControl,
    Talk,
];

impl Role {
    pub const ALL: [Role; 4] = [Role::Admin, Role::Auditor, Role::Operator, Role::Viewer];

    /// The lowercase name used in tokens and the database.
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Admin => "admin",
            Role::Auditor => "auditor",
            Role::Operator => "operator",
            Role::Viewer => "viewer",
        }
    }

    /// The role named `name`, ignoring case; `None` for any other name.
    pub fn parse(name: &str) -> Option<Role> {
        Role::ALL
            .into_iter()
            .find(|r| r.as_str().eq_ignore_ascii_case(name.trim()))
    }

    pub fn permissions(self) -> &'static [Permission] {
        match self {
            Role::Admin => ADMIN,
            Role::Auditor => AUDITOR,
            Role::Operator => OPERATOR,
            Role::Viewer => VIEWER,
        }
    }

    pub fn can(self, permission: Permission) -> bool {
        self.permissions().contains(&permission)
    }
}

impl Permission {
    /// The dotted name, such as `"cameras.write"`, as serialized.
    pub fn as_str(self) -> &'static str {
        match self {
            CamerasRead => "cameras.read",
            CamerasWrite => "cameras.write",
            LiveView => "live.view",
            RecordingsRead => "recordings.read",
            RecordingsExport => "recordings.export",
            EventsRead => "events.read",
            EventsAcknowledge => "events.acknowledge",
            PipelinesRead => "pipelines.read",
            PipelinesWrite => "pipelines.write",
            PipelinesRun => "pipelines.run",
            SourcesRead => "sources.read",
            SourcesWrite => "sources.write",
            DestinationsRead => "destinations.read",
            DestinationsWrite => "destinations.write",
            ContactsRead => "contacts.read",
            ContactsWrite => "contacts.write",
            LayoutsRead => "layouts.read",
            LayoutsWrite => "layouts.write",
            SettingsRead => "settings.read",
            SettingsWrite => "settings.write",
            UsersRead => "users.read",
            UsersManage => "users.manage",
            AuditRead => "audit.read",
            HealthRead => "health.read",
            PtzControl => "ptz.control",
            Talk => "talk",
        }
    }
}

/// A role as the role editor shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct RoleInfo {
    /// `admin`, `auditor`, `operator`, `viewer`, or a custom role's id.
    pub id: String,
    pub name: String,
    pub description: String,
    /// The four fixed roles can't be changed.
    pub built_in: bool,
    pub permissions: Vec<Permission>,
}

impl Role {
    /// The display name, such as `"Admin"`.
    pub fn name(self) -> &'static str {
        match self {
            Role::Admin => "Admin",
            Role::Auditor => "Auditor",
            Role::Operator => "Operator",
            Role::Viewer => "Viewer",
        }
    }

    pub fn description(self) -> &'static str {
        match self {
            Role::Admin => "Everything, including users and system settings.",
            Role::Auditor => "Reads everything, including the activity log; changes nothing.",
            Role::Operator => {
                "Live view, playback, export, acknowledging events, PTZ and running pipelines."
            }
            Role::Viewer => "Live view and playback only.",
        }
    }

    pub fn info(self) -> RoleInfo {
        RoleInfo {
            id: self.as_str().to_owned(),
            name: self.name().to_owned(),
            description: self.description().to_owned(),
            built_in: true,
            permissions: self.permissions().to_vec(),
        }
    }
}

/// A custom role to create, or the changes to one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct RoleRequest {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    pub permissions: Vec<Permission>,
}

/// Custom roles, which the Pro build provides; Community's [`FixedRoles`]
/// answers every change with the `pro_required` error.
#[async_trait::async_trait]
pub trait CustomRoles: Send + Sync {
    /// The custom roles, after the four fixed ones in listings.
    async fn list(&self) -> Result<Vec<RoleInfo>, crate::VmsError>;
    async fn create(&self, request: RoleRequest) -> Result<RoleInfo, crate::VmsError>;
    async fn update(&self, id: &str, request: RoleRequest) -> Result<RoleInfo, crate::VmsError>;
    async fn delete(&self, id: &str) -> Result<(), crate::VmsError>;
}

/// Community: the four fixed roles only.
pub struct FixedRoles;

#[async_trait::async_trait]
impl CustomRoles for FixedRoles {
    async fn list(&self) -> Result<Vec<RoleInfo>, crate::VmsError> {
        Ok(Vec::new())
    }

    async fn create(&self, _: RoleRequest) -> Result<RoleInfo, crate::VmsError> {
        Err(crate::pro::ROLES_CUSTOM.error())
    }

    async fn update(&self, _: &str, _: RoleRequest) -> Result<RoleInfo, crate::VmsError> {
        Err(crate::pro::ROLES_CUSTOM.error())
    }

    async fn delete(&self, _: &str) -> Result<(), crate::VmsError> {
        Err(crate::pro::ROLES_CUSTOM.error())
    }
}

/// Whether any of the named roles grants `permission`. Unknown names grant
/// nothing.
pub fn roles_can<S: AsRef<str>>(roles: &[S], permission: Permission) -> bool {
    roles
        .iter()
        .filter_map(|r| Role::parse(r.as_ref()))
        .any(|r| r.can(permission))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn community_refuses_custom_roles_with_pro_required() {
        let request = RoleRequest {
            name: "Night shift".into(),
            description: None,
            permissions: vec![LiveView],
        };
        for result in [
            FixedRoles.create(request.clone()).await.map(|_| ()),
            FixedRoles.update("x", request).await.map(|_| ()),
            FixedRoles.delete("x").await,
        ] {
            match result {
                Err(crate::VmsError::ProRequired { feature, .. }) => {
                    assert_eq!(feature, "roles.custom")
                }
                other => panic!("{other:?}"),
            }
        }
        assert!(FixedRoles.list().await.unwrap().is_empty());
    }

    #[test]
    fn every_permission_serializes_to_its_dotted_name() {
        for p in ADMIN {
            assert_eq!(serde_json::to_value(p).unwrap(), p.as_str(), "{p:?}");
        }
    }

    #[test]
    fn admin_can_do_everything_any_other_role_can() {
        for role in Role::ALL {
            for p in role.permissions() {
                assert!(Role::Admin.can(*p), "{role:?} has {p:?} but admin doesn't");
            }
        }
    }

    #[test]
    fn auditor_reads_everything_and_changes_nothing() {
        let a = Role::Auditor;
        assert!(a.can(AuditRead) && a.can(UsersRead) && a.can(SettingsRead));
        for p in [
            CamerasWrite,
            PipelinesWrite,
            PipelinesRun,
            SourcesWrite,
            DestinationsWrite,
            ContactsWrite,
            LayoutsWrite,
            SettingsWrite,
            UsersManage,
            RecordingsExport,
            EventsAcknowledge,
            PtzControl,
            Talk,
        ] {
            assert!(!a.can(p), "auditor has {p:?}");
        }
    }

    #[test]
    fn operator_runs_and_exports_but_administers_nothing() {
        let o = Role::Operator;
        for p in [
            LiveView,
            RecordingsRead,
            RecordingsExport,
            EventsAcknowledge,
            PipelinesRun,
            HealthRead,
            PtzControl,
            Talk,
        ] {
            assert!(o.can(p), "operator lacks {p:?}");
        }
        for p in [
            CamerasWrite,
            PipelinesWrite,
            SettingsRead,
            SettingsWrite,
            UsersRead,
            UsersManage,
            AuditRead,
        ] {
            assert!(!o.can(p), "operator has {p:?}");
        }
    }

    #[test]
    fn viewer_has_live_and_playback_only() {
        assert_eq!(
            Role::Viewer.permissions(),
            &[
                CamerasRead,
                LiveView,
                RecordingsRead,
                EventsRead,
                LayoutsRead
            ]
        );
    }

    #[test]
    fn role_names_parse_ignoring_case_and_unknown_names_grant_nothing() {
        assert_eq!(Role::parse("Operator"), Some(Role::Operator));
        assert_eq!(Role::parse(" AUDITOR "), Some(Role::Auditor));
        assert_eq!(Role::parse("superuser"), None);
        assert!(roles_can(&["viewer"], LiveView));
        assert!(!roles_can(&["viewer"], CamerasWrite));
        assert!(!roles_can(&["root"], CamerasRead));
        assert!(roles_can(&["viewer", "admin"], UsersManage));
    }
}
