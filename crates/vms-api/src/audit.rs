//! Recording the activity log for API requests.
//!
//! [`AuditMiddleware`] runs after authentication and before the role check,
//! so it sees every outcome: the handler's success or failure, and the role
//! check's refusal. Which requests it records, and as what, is [`action_for`].
//! Sign-in and first-run setup are recorded by their handlers, which run
//! without a signed-in user. Request bodies are never stored: only the names
//! of the fields a request sent, and for users the new role, enabled state
//! and user name, which hold no secrets.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
        ["auth", "logout", "all"] if post => ("auth.sign_out_everywhere", None),

        ["users"] if post => ("user.create", None),
        ["users", "{id}"] if patch => ("user.update", Some("id")),
        ["users", "{id}"] if delete => ("user.delete", Some("id")),
        ["users", "{id}", "api-keys"] if post => ("api_key.create", None),
        ["users", "{id}", "api-keys", "{key_id}"] if delete => ("api_key.delete", Some("key_id")),

        ["roles"] if post => ("role.create", None),
        ["roles", "{id}"] if patch => ("role.update", Some("id")),
        ["roles", "{id}"] if delete => ("role.delete", Some("id")),

        ["cameras"] if post => ("camera.create", None),
        ["cameras", "{id}"] if patch => ("camera.update", Some("id")),
        ["cameras", "{id}"] if delete => ("camera.delete", Some("id")),
        ["cameras", "{id}", "timezone"] if patch => ("camera.update", Some("id")),
        ["cameras", "{id}", "recording", "start"] if post => ("recording.start", Some("id")),
        ["cameras", "{id}", "recording", "stop"] if post => ("recording.stop", Some("id")),
        ["cameras", "{id}", "retention-policy"] if patch => ("retention.update", Some("id")),
        ["cameras", "{id}", "ptz"] if post => ("ptz.move", Some("id")),
        ["cameras", "{id}", "ptz", "presets"] if post => ("ptz.preset_save", Some("id")),

        ["events", "acknowledge"] if post => ("event.acknowledge", None),
        ["events", "{id}", "acknowledge"] if post => ("event.acknowledge", Some("id")),

        ["cameras", "{id}", "restream", "start"] if post => ("live.view", Some("id")),
        ["cameras", "{id}", "playback"] if get => ("playback.view", Some("id")),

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

/// The client's IP address: the one [`ClientAddrMiddleware`] found behind a
/// trusted proxy, else the connection's peer.
pub fn client_addr(req: &Request) -> Option<String> {
    if let Some(ClientAddr(ip)) = req.extensions().get::<ClientAddr>() {
        return Some(ip.to_string());
    }
    peer_ip(req).map(|ip| ip.to_string())
}

fn peer_ip(req: &Request) -> Option<std::net::IpAddr> {
    req.remote_addr()
        .clone()
        .into_std()
        .map(|a| a.ip().to_canonical())
}

/// The client's address behind a trusted proxy, in the request's extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientAddr(pub std::net::IpAddr);

/// Takes the client's address from `Forwarded` or `X-Forwarded-For` when
/// the peer is one of the trusted proxies, for everything that logs or
/// checks where a request came from.
pub struct ClientAddrMiddleware(pub Arc<vms_core::net::TrustedProxies>);

#[async_trait]
impl Handler for ClientAddrMiddleware {
    async fn handle(
        &self,
        req: &mut Request,
        _depot: &mut Depot,
        _res: &mut Response,
        _ctrl: &mut FlowCtrl,
    ) {
        if self.0.is_empty() {
            return;
        }
        let Some(peer) = peer_ip(req) else {
            return;
        };
        let forwarded = req.header::<String>("forwarded");
        let xff = req.header::<String>("x-forwarded-for");
        let client = self.0.client_ip(peer, forwarded.as_deref(), xff.as_deref());
        req.extensions_mut().insert(ClientAddr(client));
    }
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
        resource_name: None,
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

/// How long a viewing session lasts without a request: within it, more
/// live or playback requests of one user and camera make no new entry.
pub const VIEWING_IDLE: Duration = Duration::from_secs(10 * 60);

/// Live and playback viewing sessions over HTTP, so the activity log has one
/// entry per session instead of one per request or segment.
#[derive(Default)]
pub struct ViewingSessions {
    last: Mutex<HashMap<(uuid::Uuid, &'static str, String), Instant>>,
}

impl ViewingSessions {
    /// Notes a request; true when it starts a new session.
    pub fn begin(&self, user: uuid::Uuid, action: &'static str, target: &str) -> bool {
        self.begin_at(user, action, target, Instant::now())
    }

    fn begin_at(&self, user: uuid::Uuid, action: &'static str, target: &str, now: Instant) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if last.len() > 10_000 {
            last.retain(|_, t| now.duration_since(*t) < VIEWING_IDLE);
        }
        let previous = last.insert((user, action, target.to_owned()), now);
        previous.is_none_or(|t| now.duration_since(t) >= VIEWING_IDLE)
    }

    /// Whether `user` has a session of `action` going, which this request
    /// then keeps going.
    pub fn continues(&self, user: uuid::Uuid, action: &'static str) -> bool {
        self.continues_at(user, action, Instant::now())
    }

    fn continues_at(&self, user: uuid::Uuid, action: &'static str, now: Instant) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let mut going = false;
        for ((u, a, _), t) in last.iter_mut() {
            if *u == user && *a == action && now.duration_since(*t) < VIEWING_IDLE {
                *t = now;
                going = true;
            }
        }
        going
    }
}

/// Records the requests [`action_for`] names, after they ran.
#[derive(Default)]
pub struct AuditMiddleware {
    viewing: ViewingSessions,
}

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
        // A deleted target can't be looked up afterwards, so its name is
        // taken before the request runs.
        let name_before = match (&found, depot.obtain::<crate::state::AppState>()) {
            (Some((action, Some(param))), Ok(state)) if *req.method() == Method::DELETE => {
                match req.param::<String>(param) {
                    Some(id) => state.audit_repo.target_name(action.target_type, &id).await,
                    None => None,
                }
            }
            _ => None,
        };
        ctrl.call_next(req, depot, res).await;
        let Some((action, param)) = found else {
            return;
        };
        let claims = depot.obtain::<AuthClaims>().ok().cloned();
        let status = res.status_code.unwrap_or(StatusCode::OK);
        let outcome = outcome(status);
        if outcome == AuditOutcome::Success && !self.new_viewing(action.name, &claims, req) {
            return;
        }
        let sink = match depot.obtain::<Recorder>() {
            Ok(r) => r.0.clone(),
            Err(_) => match depot.obtain::<crate::state::AppState>() {
                Ok(state) => state.audit_sink.clone(),
                Err(_) => return,
            },
        };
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
        let mut entry = entry(action, claims.as_ref(), req, target_id, outcome, detail);
        entry.resource_name = response_name(response.as_ref()).or(name_before);
        write(sink.as_ref(), entry).await;
    }
}

impl AuditMiddleware {
    /// Whether a successful request is worth an entry: always, except live
    /// and playback within a viewing session, and clip ranges past the first
    /// or during playback.
    fn new_viewing(&self, action: &str, claims: &Option<AuthClaims>, req: &Request) -> bool {
        let user = claims.as_ref().map(|c| c.user_id);
        let target = req.param::<String>("id").unwrap_or_default();
        match (action, user) {
            ("clip.download", _) if !from_start(req) => false,
            ("clip.download", Some(u)) => !self.viewing.continues(u, "playback.view"),
            ("live.view", Some(u)) => {
                let quality = req.query::<String>("quality").unwrap_or_default();
                self.viewing
                    .begin(u, "live.view", &format!("{target}/{quality}"))
            }
            ("playback.view", Some(u)) => self.viewing.begin(u, "playback.view", &target),
            _ => true,
        }
    }
}

/// Whether a clip request starts at its first byte (no range, or `bytes=0-`).
fn from_start(req: &Request) -> bool {
    match req.header::<String>("range") {
        None => true,
        Some(range) => range.trim().starts_with("bytes=0-"),
    }
}

/// The name a response gives its object, such as a created camera's.
fn response_name(response: Option<&serde_json::Value>) -> Option<String> {
    let r = response?;
    r.get("name")
        .or_else(|| r.get("username"))
        .and_then(|n| n.as_str())
        .map(str::to_owned)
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
/// role, enabled state and name, the activity log's retention, the events
/// an acknowledgement names).
async fn request_detail(action: &str, req: &mut Request) -> serde_json::Value {
    let mut detail = serde_json::json!({});
    if action == "settings.import" {
        return detail;
    }
    // Viewing entries say what was watched: the quality asked for, or where
    // playback started.
    for key in ["quality", "at"] {
        if let Some(v) = req.query::<String>(key) {
            if matches!(
                (action, key),
                ("live.view", "quality") | ("playback.view", "at")
            ) {
                detail[key] = v.into();
            }
        }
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
    if action == "event.acknowledge" {
        if let Some(ids) = body.get("event_ids") {
            detail["event_ids"] = ids.clone();
        }
    }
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
                Method::POST,
                "auth/logout/all",
                Some(("auth.sign_out_everywhere", None)),
            ),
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
                "events/{id}/acknowledge",
                Some(("event.acknowledge", Some("id"))),
            ),
            (
                Method::POST,
                "events/acknowledge",
                Some(("event.acknowledge", None)),
            ),
            (Method::GET, "events", None),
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
    fn viewing_makes_one_entry_per_session() {
        let v = ViewingSessions::default();
        let (alice, bob) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let t0 = Instant::now();
        let later = |secs| t0 + Duration::from_secs(secs);
        assert!(v.begin_at(alice, "playback.view", "cam1", t0));
        assert!(!v.begin_at(alice, "playback.view", "cam1", later(60)));
        assert!(v.begin_at(alice, "playback.view", "cam2", later(60)));
        assert!(v.begin_at(bob, "playback.view", "cam1", later(60)));
        assert!(v.begin_at(alice, "live.view", "cam1", later(60)));
        // Clip segments during playback keep it going without entries.
        assert!(v.continues_at(alice, "playback.view", later(500)));
        assert!(!v.begin_at(alice, "playback.view", "cam1", later(1000)));
        // Idle long enough, it's a new session.
        assert!(v.begin_at(alice, "playback.view", "cam1", later(1000 + 601)));
        assert!(!v.continues_at(bob, "playback.view", later(5000)));
    }

    #[tokio::test]
    async fn the_client_is_taken_from_forwarding_headers_of_trusted_proxies_only() {
        use salvo::test::{ResponseExt, TestClient};

        #[handler]
        async fn echo(req: &mut Request, res: &mut Response) {
            res.render(client_addr(req).unwrap_or_default());
        }
        /// The test client has no peer; this one connects from loopback.
        #[handler]
        async fn from_loopback(req: &mut Request) {
            let peer: std::net::SocketAddr = "127.0.0.1:50000".parse().unwrap();
            *req.remote_addr_mut() = peer.into();
        }
        let proxies = vms_core::net::TrustedProxies::parse(&["127.0.0.1"]).unwrap();
        let trusting = Service::new(
            Router::new()
                .hoop(from_loopback)
                .hoop(ClientAddrMiddleware(Arc::new(proxies)))
                .get(echo),
        );
        let trusting_none = Service::new(
            Router::new()
                .hoop(from_loopback)
                .hoop(ClientAddrMiddleware(Arc::default()))
                .get(echo),
        );
        let mut res = TestClient::get("http://127.0.0.1/")
            .add_header("x-forwarded-for", "203.0.113.9", true)
            .send(&trusting)
            .await;
        assert_eq!(res.take_string().await.unwrap(), "203.0.113.9");
        let mut res = TestClient::get("http://127.0.0.1/")
            .add_header("x-forwarded-for", "203.0.113.9", true)
            .send(&trusting_none)
            .await;
        assert_eq!(res.take_string().await.unwrap(), "127.0.0.1");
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
