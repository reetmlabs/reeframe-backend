//! What each endpoint requires, and the middleware that enforces it.
//!
//! Every protected route is listed in [`rule`] by method and route pattern.
//! A route missing from the list is admin-only, so a new endpoint is never
//! open by accident. A few endpoints let any signed-in user through and check
//! "self or permission" in the handler (a user's own account and API keys).

use salvo::http::Method;
use salvo::prelude::*;
use vms_core::rbac::{roles_can, Permission, Role};
use vms_core::AuthClaims;

use crate::error::ApiError;

/// What a route requires of the caller's role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rule {
    /// Any signed-in user; the handler checks the rest.
    SignedIn,
    Need(Permission),
    /// Not listed: Admin only.
    AdminOnly,
}

/// The rule for `method` on the route pattern `path`, as Salvo matched it
/// (such as `cameras/{id}/recording/start`).
pub fn rule(method: &Method, path: &str) -> Rule {
    use Permission::*;
    let get = *method == Method::GET;
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let read_write = |read, write| Rule::Need(if get { read } else { write });
    match parts.as_slice() {
        ["auth", "me" | "logout"] | ["auth", "logout", "all"] | ["system", "license"] => {
            Rule::SignedIn
        }

        ["users"] | ["roles", ..] => read_write(UsersRead, UsersManage),
        ["users", "{id}"] if *method == Method::DELETE => Rule::Need(UsersManage),
        ["users", "{id}"] => Rule::SignedIn,
        ["users", "{id}", "api-keys", ..] => Rule::SignedIn,

        ["restream", "credentials"] | ["live", "sessions", ..] => Rule::Need(LiveView),

        ["cameras", "{id}", "restream", _] => Rule::Need(LiveView),
        ["cameras", "{id}", "recordings", ..]
        | ["cameras", "{id}", "playback"]
        | ["cameras", "{id}", "thumbnails", ..] => Rule::Need(RecordingsRead),
        ["cameras", "{id}", "events"] => Rule::Need(EventsRead),
        ["cameras", "{id}", "ptz", ..] => Rule::Need(PtzControl),
        ["events"] | ["events", "{id}", "snapshot"] => Rule::Need(EventsRead),
        ["events", "acknowledge"] | ["events", "{id}", "acknowledge"] => {
            Rule::Need(EventsAcknowledge)
        }
        ["cameras", ..] => read_write(CamerasRead, CamerasWrite),
        ["discovery", ..] => Rule::Need(CamerasWrite),

        ["recordings", "export"] | ["export-jobs", ..] => Rule::Need(RecordingsExport),
        ["recordings", ..] => Rule::Need(RecordingsRead),

        ["pipelines", "{id}", "trigger"] => Rule::Need(PipelinesRun),
        ["pipelines", ..] => read_write(PipelinesRead, PipelinesWrite),

        ["sources", ..] => read_write(SourcesRead, SourcesWrite),
        ["destinations", ..] => read_write(DestinationsRead, DestinationsWrite),
        ["contacts" | "contact-lists", ..] => read_write(ContactsRead, ContactsWrite),
        ["tile-profiles", ..] => read_write(LayoutsRead, LayoutsWrite),
        ["system", "health" | "logs"] => Rule::Need(HealthRead),
        ["system", ..] => read_write(SettingsRead, SettingsWrite),

        ["audit", "settings" | "redactions"] if !get => Rule::Need(SettingsWrite),
        ["audit", ..] => Rule::Need(AuditRead),

        _ => Rule::AdminOnly,
    }
}

/// Whether claims with `roles` pass `rule`.
pub fn allows<S: AsRef<str>>(roles: &[S], rule: Rule) -> bool {
    match rule {
        Rule::SignedIn => true,
        Rule::Need(p) => roles_can(roles, p),
        Rule::AdminOnly => roles
            .iter()
            .any(|r| Role::parse(r.as_ref()) == Some(Role::Admin)),
    }
}

/// Whether the caller has `permission`.
pub fn caller_can(depot: &Depot, permission: Permission) -> bool {
    depot
        .obtain::<AuthClaims>()
        .is_ok_and(|c| roles_can(&c.roles, permission))
}

/// Rejects a request with 403 unless the caller's role passes the route's
/// [`rule`]. Runs after [`crate::middleware::AuthMiddleware`].
pub struct AccessMiddleware;

#[async_trait]
impl Handler for AccessMiddleware {
    async fn handle(
        &self,
        req: &mut Request,
        depot: &mut Depot,
        res: &mut Response,
        ctrl: &mut FlowCtrl,
    ) {
        let rule = rule(req.method(), req.matched_path());
        let allowed = depot
            .obtain::<AuthClaims>()
            .is_ok_and(|c| allows(&c.roles, rule));
        if allowed {
            return;
        }
        let error = match rule {
            Rule::Need(p) => ApiError::missing_permission(p),
            _ => ApiError::forbidden("only an admin may do this"),
        };
        error.write(req, depot, res).await;
        ctrl.skip_rest();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_map_to_their_permissions() {
        use Permission::*;
        let cases = [
            (Method::GET, "cameras", Rule::Need(CamerasRead)),
            (Method::POST, "cameras", Rule::Need(CamerasWrite)),
            (
                Method::POST,
                "cameras/{id}/recording/start",
                Rule::Need(CamerasWrite),
            ),
            (
                Method::POST,
                "cameras/{id}/restream/start",
                Rule::Need(LiveView),
            ),
            (
                Method::GET,
                "cameras/{id}/playback",
                Rule::Need(RecordingsRead),
            ),
            (
                Method::GET,
                "cameras/{id}/recordings/{recording_id}/thumbnails",
                Rule::Need(RecordingsRead),
            ),
            (
                Method::PATCH,
                "cameras/{id}/retention-policy",
                Rule::Need(CamerasWrite),
            ),
            (
                Method::GET,
                "recordings/{id}/stream",
                Rule::Need(RecordingsRead),
            ),
            (
                Method::POST,
                "recordings/export",
                Rule::Need(RecordingsExport),
            ),
            (
                Method::GET,
                "export-jobs/{id}/download",
                Rule::Need(RecordingsExport),
            ),
            (
                Method::POST,
                "pipelines/{id}/trigger",
                Rule::Need(PipelinesRun),
            ),
            (
                Method::POST,
                "pipelines/{id}/enable",
                Rule::Need(PipelinesWrite),
            ),
            (
                Method::PUT,
                "pipelines/{id}/graph",
                Rule::Need(PipelinesWrite),
            ),
            (Method::GET, "events", Rule::Need(EventsRead)),
            (
                Method::POST,
                "events/{id}/acknowledge",
                Rule::Need(EventsAcknowledge),
            ),
            (
                Method::POST,
                "events/acknowledge",
                Rule::Need(EventsAcknowledge),
            ),
            (Method::GET, "system/settings", Rule::Need(SettingsRead)),
            (Method::GET, "system/health", Rule::Need(HealthRead)),
            (Method::GET, "system/logs", Rule::Need(HealthRead)),
            (Method::GET, "system/license", Rule::SignedIn),
            (Method::POST, "cameras/{id}/ptz", Rule::Need(PtzControl)),
            (
                Method::POST,
                "system/config-file",
                Rule::Need(SettingsWrite),
            ),
            (
                Method::POST,
                "discovery/onvif/probe",
                Rule::Need(CamerasWrite),
            ),
            (Method::POST, "cameras/probe", Rule::Need(CamerasWrite)),
            (Method::GET, "events/{id}/snapshot", Rule::Need(EventsRead)),
            (Method::GET, "users", Rule::Need(UsersRead)),
            (Method::GET, "roles", Rule::Need(UsersRead)),
            (Method::POST, "roles", Rule::Need(UsersManage)),
            (Method::DELETE, "roles/{id}", Rule::Need(UsersManage)),
            (Method::DELETE, "users/{id}", Rule::Need(UsersManage)),
            (Method::PATCH, "users/{id}", Rule::SignedIn),
            (Method::GET, "auth/me", Rule::SignedIn),
            (Method::GET, "something/new", Rule::AdminOnly),
        ];
        for (method, path, expected) in cases {
            assert_eq!(rule(&method, path), expected, "{method} {path}");
        }
    }

    #[test]
    fn admin_only_routes_admit_admins_alone() {
        assert!(allows(&["admin"], Rule::AdminOnly));
        assert!(!allows(&["auditor"], Rule::AdminOnly));
        assert!(allows(&["viewer"], Rule::SignedIn));
        assert!(!allows::<&str>(&[], Rule::Need(Permission::CamerasRead)));
    }
}

#[cfg(test)]
mod spec_tests {
    use vms_core::rbac::Role;

    const SPEC: &str = include_str!("../../../docs/openapi.yaml");

    #[test]
    fn the_openapi_spec_lists_every_permission_and_pro_feature() {
        for p in Role::Admin.permissions() {
            assert!(
                SPEC.contains(&format!("- {}\n", p.as_str())),
                "{}",
                p.as_str()
            );
        }
        for f in vms_core::pro::ALL {
            assert!(SPEC.contains(f.id), "{}", f.id);
        }
    }
}
