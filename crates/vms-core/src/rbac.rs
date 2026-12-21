//! The four fixed roles and what each may do.
//!
//! A role maps to a fixed set of [`Permission`]s; nothing is stored per user
//! but the role. `GET /auth/me` returns the permissions, so the desktop app
//! never hardcodes what a role can do. Custom roles are a Pro feature.

use serde::{Deserialize, Serialize};

/// A user's role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
        }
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
