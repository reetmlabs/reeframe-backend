//! Recording the activity log for API requests.
//!
//! [`AuditMiddleware`] runs after authentication and before the role check,
//! so it sees every outcome: the handler's success or failure, and the role
//! check's refusal. Which requests it records, and as what, is [`action_for`].
//! Sign-in and first-run setup are recorded by their handlers, which run
//! without a signed-in user. Request bodies are never stored: only the names
//! of the fields a request sent, and for users the new role, enabled state
//! and user name, which hold no secrets.

use std::sync::Arc;

use salvo::http::{Method, ResBody};
use salvo::prelude::*;
use uuid::Uuid;
use vms_core::audit::{find_action, AuditAction};
use vms_core::{AuditEntry, AuditOutcome, AuditSink, AuthClaims};

/// The action a request to `path` (the route pattern) with `method` records,
/// and the path parameter that names its target, if any.
pub fn action_for(
    method: &Method,
    path: &str,
) -> Option<(&'static AuditAction, Option<&'static str>)> {
    let get = *method == Method::GET;
    let post = *method == Method::POST;
    let patch = *method == Method::PATCH || *method == Method::PUT;
    let delete = *method == Method::DELETE;
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let (name, param) = match parts.as_slice() {
        ["auth", "logout"] if post => ("auth.sign_out", None),

        ["users"] if post => ("user.create", None),
        ["users", "{id}"] if patch => ("user.update", Some("id")),
        ["users", "{id}"] if delete => ("user.delete", Some("id")),
        ["users", "{id}", "api-keys"] if post => ("api_key.create", None),
        ["users", "{id}", "api-keys", "{key_id}"] if delete => ("api_key.delete", Some("key_id")),

        ["cameras"] if post => ("camera.create", None),
        ["cameras", "{id}"] if patch => ("camera.update", Some("id")),
        ["cameras", "{id}"] if delete => ("camera.delete", Some("id")),
        ["cameras", "{id}", "timezone"] if patch => ("camera.update", Some("id")),
        ["cameras", "{id}", "recording", "start"] if post => ("recording.start", Some("id")),
        ["cameras", "{id}", "recording", "stop"] if post => ("recording.stop", Some("id")),
        ["cameras", "{id}", "retention-policy"] if patch => ("retention.update", Some("id")),

        ["recordings", "export"] if post => ("recording.export", None),
        ["export-jobs", "{id}", "download"] if get => ("export.download", Some("id")),
        ["recordings", "{id}", "stream"] if get => ("clip.download", Some("id")),

        ["pipelines"] if post => ("pipeline.create", None),
        ["pipelines", "{id}"] if delete => ("pipeline.delete", Some("id")),
        ["pipelines", "{id}", "trigger"] if post => ("pipeline.run", Some("id")),
        ["pipelines", "{id}", ..] if !get => ("pipeline.update", Some("id")),

        ["sources"] if post => ("source.create", None),
        ["sources", "{id}"] if patch => ("source.update", Some("id")),
        ["sources", "{id}"] if delete => ("source.delete", Some("id")),
        ["destinations"] if post => ("destination.create", None),
        ["destinations", "{id}"] if patch => ("destination.update", Some("id")),
        ["destinations", "{id}"] if delete => ("destination.delete", Some("id")),

        ["system", "settings"] if patch => ("settings.update", None),
        ["system", "config-file"] if post => ("settings.import", None),
        ["restream", "credentials"] if get => ("restream.credentials_read", None),

        ["audit", "settings"] if patch => ("audit.settings_update", None),
        ["audit", "export"] if post => ("audit.export", None),
        ["audit", "reports"] if get => ("audit.reports", None),
        ["audit", "redactions"] if post => ("audit.redact", None),
        _ => return None,
    };
    Some((
        find_action(name).expect("every recorded action is in ACTIONS"),
        param,
    ))
}

/// How a response ended for the activity log.
pub fn outcome(status: StatusCode) -> AuditOutcome {
    if status.is_success() || status.is_redirection() {
        AuditOutcome::Success
    } else if status == StatusCode::FORBIDDEN || status == StatusCode::UNAUTHORIZED {
        AuditOutcome::Denied
    } else {
        AuditOutcome::Failure
    }
}

/// The client's IP address, as the connection gives it.
pub fn client_addr(req: &Request) -> Option<String> {
    req.remote_addr()
        .clone()
        .into_std()
        .map(|a| a.ip().to_canonical().to_string())
}

/// An entry for `action` by `claims` from `req`.
pub fn entry(
    action: &AuditAction,
    claims: Option<&AuthClaims>,
    req: &Request,
    target_id: Option<String>,
    outcome: AuditOutcome,
    detail: serde_json::Value,
) -> AuditEntry {
    AuditEntry {
        id: Uuid::new_v4(),
        occurred_at: chrono::Utc::now(),
        actor_id: claims.map(|c| c.user_id),
        actor_name: claims.map(|c| c.username.clone()),
        actor_role: claims.and_then(|c| c.roles.first().cloned()),
        client_addr: client_addr(req),
        action: action.name.to_owned(),
        resource_type: action.target_type.to_owned(),
        resource_id: target_id,
        outcome,
        metadata: detail,
    }
}

/// Writes `entry`, logging instead of failing the request when it can't.
pub async fn write(sink: &dyn AuditSink, entry: AuditEntry) {
    let action = entry.action.clone();
    if let Err(e) = sink.record(entry).await {
        tracing::error!(action, error = %e, "Cannot write an activity log entry");
    }
}

/// A sink for the activity log in the `Depot`, used instead of
/// `AppState::audit_sink` when present (tests run without an `AppState`).
#[derive(Clone)]
pub struct Recorder(pub Arc<dyn AuditSink>);

/// Records the requests [`action_for`] names, after they ran.
pub struct AuditMiddleware;

#[async_trait]
impl Handler for AuditMiddleware {
    async fn handle(
        &self,
        req: &mut Request,
        depot: &mut Depot,
        res: &mut Response,
        ctrl: &mut FlowCtrl,
    ) {
        let found = action_for(req.method(), req.matched_path());
        ctrl.call_next(req, depot, res).await;
        let Some((action, param)) = found else {
            return;
        };
        if action.name == "clip.download" && !from_start(req) {
            // Players fetch a clip in ranges; only the first counts.
            return;
        }
        let sink = match depot.obtain::<Recorder>() {
            Ok(r) => r.0.clone(),
            Err(_) => match depot.obtain::<crate::state::AppState>() {
                Ok(state) => state.audit_sink.clone(),
                Err(_) => return,
            },
        };
        let claims = depot.obtain::<AuthClaims>().ok().cloned();
        let status = res.status_code.unwrap_or(StatusCode::OK);
        let outcome = outcome(status);
        let response = response_json(res);
        let target_id = match param {
            Some(p) => req.param::<String>(p),
            None if action.name == "auth.sign_out" => {
                claims.as_ref().map(|c| c.user_id.to_string())
            }
            None => response
                .as_ref()
                .and_then(|r| r.get("id"))
                .and_then(|id| id.as_str())
                .map(str::to_owned),
        };
        let mut detail = request_detail(action.name, req).await;
        if outcome != AuditOutcome::Success {
            let reason = response.as_ref().and_then(|r| {
                r.get("error")
                    .or_else(|| r.get("message"))
                    .and_then(|m| m.as_str())
                    .map(str::to_owned)
            });
            if let Some(reason) = reason {
                detail["reason"] = reason.into();
            }
        }
        let entry = entry(action, claims.as_ref(), req, target_id, outcome, detail);
        write(sink.as_ref(), entry).await;
    }
}

/// Whether a clip request starts at its first byte (no range, or `bytes=0-`).
fn from_start(req: &Request) -> bool {
    match req.header::<String>("range") {
        None => true,
        Some(range) => range.trim().starts_with("bytes=0-"),
    }
}

/// The response's JSON body, when it has one.
fn response_json(res: &Response) -> Option<serde_json::Value> {
    match &res.body {
        ResBody::Once(bytes) => serde_json::from_slice(bytes).ok(),
        _ => None,
    }
}

/// What a request changed, without values that could be secret: the names
/// of the fields or settings it sent, and only whitelisted values (a user's
/// role, enabled state and name, the activity log's retention).
async fn request_detail(action: &str, req: &mut Request) -> serde_json::Value {
    let mut detail = serde_json::json!({});
    if action == "settings.import" {
        return detail;
    }
    let Ok(bytes) = req.payload().await else {
        return detail;
    };
    let Ok(serde_json::Value::Object(body)) = serde_json::from_slice::<serde_json::Value>(bytes)
    else {
        return detail;
    };
    let mut fields: Vec<&String> = body.keys().collect();
    fields.sort();
    detail["fields"] = serde_json::json!(fields);
    if action.starts_with("user.") || action == "audit.settings_update" {
        for key in ["role", "enabled", "username", "retention_days"] {
            if let Some(v) = body.get(key) {
                detail[key] = v.clone();
            }
        }
    }
    detail
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_requests_record_their_action_and_target() {
        let cases = [
            (Method::POST, "auth/logout", Some(("auth.sign_out", None))),
            (
                Method::PATCH,
                "users/{id}",
                Some(("user.update", Some("id"))),
            ),
            (
                Method::DELETE,
                "users/{id}/api-keys/{key_id}",
                Some(("api_key.delete", Some("key_id"))),
            ),
            (Method::POST, "cameras", Some(("camera.create", None))),
            (
                Method::POST,
                "cameras/{id}/recording/stop",
                Some(("recording.stop", Some("id"))),
            ),
            (
                Method::PATCH,
                "cameras/{id}/retention-policy",
                Some(("retention.update", Some("id"))),
            ),
            (
                Method::POST,
                "pipelines/{id}/trigger",
                Some(("pipeline.run", Some("id"))),
            ),
            (
                Method::PATCH,
                "pipelines/{id}/nodes/{node_id}",
                Some(("pipeline.update", Some("id"))),
            ),
            (
                Method::GET,
                "restream/credentials",
                Some(("restream.credentials_read", None)),
            ),
            (
                Method::GET,
                "export-jobs/{id}/download",
                Some(("export.download", Some("id"))),
            ),
            (
                Method::PATCH,
                "system/settings",
                Some(("settings.update", None)),
            ),
            (Method::GET, "cameras", None),
            (Method::GET, "pipelines/{id}/runs", None),
            (Method::GET, "audit/events", None),
        ];
        for (method, path, expected) in cases {
            let found = action_for(&method, path).map(|(a, p)| (a.name, p));
            assert_eq!(found, expected, "{method} {path}");
        }
    }

    #[test]
    fn outcomes_follow_the_status() {
        assert_eq!(outcome(StatusCode::CREATED), AuditOutcome::Success);
        assert_eq!(outcome(StatusCode::FORBIDDEN), AuditOutcome::Denied);
        assert_eq!(outcome(StatusCode::UNAUTHORIZED), AuditOutcome::Denied);
        assert_eq!(outcome(StatusCode::BAD_REQUEST), AuditOutcome::Failure);
        assert_eq!(
            outcome(StatusCode::INTERNAL_SERVER_ERROR),
            AuditOutcome::Failure
        );
    }
}
