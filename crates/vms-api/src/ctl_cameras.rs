//! The camera list on a live session's `ctl` DataChannel: `cameras.list`
//! answered with `cameras`, and `cameras.changed` pushed when the list a
//! session's user may see changes. See `routes/ctl_cameras.md`.
//!
//! The WebRTC engine owns the channel. It hands this module the ctl requests
//! it doesn't handle itself ([`CtlCameras::handle`]) and sends what this
//! module gives it through a [`CtlSender`].

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use uuid::Uuid;
use vms_core::rbac::{roles_can, Permission};
use vms_core::VmsError;
use vms_media::SessionRoles;

/// Most cameras in one `cameras` reply.
pub const PAGE_SIZE: usize = 50;
/// Bytes a `cameras` reply may use, under the ctl channel's 16 KiB limit.
const PAGE_BUDGET: usize = 14 * 1024;
/// Longest camera name sent, in characters; longer names are cut.
pub const MAX_NAME_CHARS: usize = 128;
/// Most groups sent per camera, and the longest group name in characters.
pub const MAX_GROUPS: usize = 16;
pub const MAX_GROUP_CHARS: usize = 64;
/// Longest string `id` the ctl channel takes.
const MAX_ID: usize = 64;

/// Sends a message on a session's `ctl` channel. Dropped when the session
/// has no open channel.
pub trait CtlSender: Send + Sync {
    fn send(&self, session_id: &str, message: &str);
}

/// Whether a camera's video flows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CameraState {
    Online,
    Offline,
    Unknown,
}

impl CameraState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Offline => "offline",
            Self::Unknown => "unknown",
        }
    }
}

/// One camera, with only what the ctl list shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CtlCamera {
    pub id: Uuid,
    pub name: String,
    pub groups: Vec<String>,
    pub state: CameraState,
    pub has_sub: bool,
    /// IANA name of the zone the camera's recording days are counted in.
    pub time_zone: String,
    pub enabled: bool,
    /// Whether the camera records now.
    pub recording: bool,
}

/// Where the cameras come from.
#[async_trait::async_trait]
pub trait CameraSource: Send + Sync {
    /// Every camera, enabled or not.
    async fn cameras(&self) -> Result<Vec<CtlCamera>, VmsError>;
}

/// The cameras in the database, with the state `status` reports and
/// whether `recording` says they record.
pub struct RepoCameras {
    pub repo: vms_db::CameraRepo,
    pub status: Arc<dyn Fn(Uuid) -> vms_media::CameraStatus + Send + Sync>,
    /// The `[recordings] timezone` default for cameras without their own.
    pub default_timezone: String,
    pub recording: Arc<dyn Fn(Uuid) -> bool + Send + Sync>,
}

#[async_trait::async_trait]
impl CameraSource for RepoCameras {
    async fn cameras(&self) -> Result<Vec<CtlCamera>, VmsError> {
        Ok(self
            .repo
            .list()
            .await?
            .into_iter()
            .map(|m| CtlCamera {
                enabled: m.enabled,
                recording: m.enabled && (self.recording)(m.id),
                id: m.id,
                groups: m.group_names(),
                state: if m.enabled {
                    state_of(&(self.status)(m.id))
                } else {
                    CameraState::Unknown
                },
                has_sub: m.sub_rtsp_url.is_some(),
                time_zone: vms_engine::time_helpers::camera_zone(
                    m.timezone.as_deref(),
                    &self.default_timezone,
                )
                .name()
                .to_owned(),
                name: m.name,
            })
            .collect())
    }
}

/// `online` while video flows, `offline` while a wanted stream is down,
/// `unknown` otherwise (not opened yet, or not wanted).
pub fn state_of(status: &vms_media::CameraStatus) -> CameraState {
    if status.live {
        CameraState::Online
    } else if status.down_since.is_some() {
        CameraState::Offline
    } else {
        CameraState::Unknown
    }
}

/// Answers `cameras.list` and pushes `cameras.changed`.
pub struct CtlCameras {
    source: Arc<dyn CameraSource>,
    roles: Arc<SessionRoles>,
    sender: Arc<dyn CtlSender>,
    /// What each session was last told, as a fingerprint of the list its
    /// user may see.
    told: Mutex<HashMap<String, u64>>,
    /// Serializes change checks, so two at once don't both push.
    checking: tokio::sync::Mutex<()>,
    /// Answers `recordings.days` on the same channel, when set.
    recordings: Option<Arc<crate::ctl_recordings::CtlRecordings>>,
}

impl CtlCameras {
    pub fn new(
        source: Arc<dyn CameraSource>,
        roles: Arc<SessionRoles>,
        sender: Arc<dyn CtlSender>,
    ) -> Self {
        Self {
            source,
            roles,
            sender,
            told: Mutex::new(HashMap::new()),
            checking: tokio::sync::Mutex::new(()),
            recordings: None,
        }
    }

    /// Also answers `recordings.days` with `recordings`.
    pub fn with_recordings(
        mut self,
        recordings: Arc<crate::ctl_recordings::CtlRecordings>,
    ) -> Self {
        self.recordings = Some(recordings);
        self
    }

    /// The reply to a ctl request of `session_id`, or `None` when the request
    /// is not one of this module's.
    pub async fn handle(&self, session_id: &str, request: &[u8]) -> Option<String> {
        let Ok(Value::Object(m)) = serde_json::from_slice::<Value>(request) else {
            return None;
        };
        if m.get("type").and_then(Value::as_str) != Some("cameras.list") {
            return None;
        }
        let id = match m.get("id") {
            Some(Value::Number(n)) => Value::Number(n.clone()),
            Some(Value::String(s)) if s.len() <= MAX_ID => Value::String(s.clone()),
            _ => {
                return Some(error(
                    &Value::Null,
                    "bad_message",
                    "id must be a number or a short string",
                ))
            }
        };
        if m.get("v").and_then(Value::as_u64) != Some(1) {
            return Some(error(&id, "bad_version", "v must be 1"));
        }
        let after = match m.get("after") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => match s.parse::<Uuid>() {
                Ok(after) => Some(after),
                Err(_) => {
                    return Some(error(
                        &id,
                        "bad_message",
                        "after must be null or a next from an earlier reply",
                    ))
                }
            },
            Some(_) => {
                return Some(error(
                    &id,
                    "bad_message",
                    "after must be null or a next from an earlier reply",
                ))
            }
        };
        if !self.may_see(session_id) {
            return Some(error(&id, "denied", "listing cameras needs live.view"));
        }
        let cameras = match self.source.cameras().await {
            Ok(cameras) => cameras,
            Err(e) => {
                tracing::warn!(error = %e, "Could not list cameras for a ctl request");
                return Some(error(&id, "unavailable", "the camera list is unavailable"));
            }
        };
        self.told
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), fingerprint(&cameras));
        Some(page(&id, cameras, after))
    }

    /// Pushes `cameras.changed` to every session whose user may now see a
    /// different list than it was last told. Call after cameras or roles
    /// change.
    pub async fn changed(&self) {
        let _one_at_a_time = self.checking.lock().await;
        let cameras = match self.source.cameras().await {
            Ok(cameras) => cameras,
            Err(e) => {
                tracing::warn!(error = %e, "Could not list cameras to check for changes");
                return;
            }
        };
        let visible = fingerprint(&cameras);
        let hidden = fingerprint(&[]);
        let sessions = self.roles.sessions();
        let mut told = self.told.lock().unwrap();
        told.retain(|session_id, _| sessions.contains_key(session_id));
        for (session_id, owner) in sessions {
            let now = if roles_can(&owner.roles, Permission::LiveView) {
                visible
            } else {
                hidden
            };
            if told.insert(session_id.clone(), now) != Some(now) {
                self.sender.send(&session_id, CHANGED);
            }
        }
    }

    /// Answers a ctl request of `session_id` through the sender, when it is
    /// one of this module's.
    pub async fn answer(&self, session_id: &str, request: &str) {
        let mut reply = self.handle(session_id, request.as_bytes()).await;
        if let (None, Some(recordings)) = (&reply, &self.recordings) {
            reply = recordings.handle(session_id, request.as_bytes()).await;
        }
        if let Some(reply) = reply {
            self.sender.send(session_id, &reply);
        }
    }

    /// Whether `request` is one [`Self::answer`] replies to, by its type.
    fn claims(&self, request: &str) -> bool {
        let Ok(m) = serde_json::from_str::<Value>(request) else {
            return false;
        };
        match m.get("type").and_then(Value::as_str) {
            Some("cameras.list") => true,
            Some(kind) if crate::ctl_recordings::CtlRecordings::answers(kind) => {
                self.recordings.is_some()
            }
            _ => false,
        }
    }

    fn may_see(&self, session_id: &str) -> bool {
        self.roles
            .owner(session_id)
            .is_some_and(|o| roles_can(&o.roles, Permission::LiveView))
    }
}

impl CtlSender for vms_media::LiveSessions {
    fn send(&self, session_id: &str, message: &str) {
        self.ctl_send(session_id, message);
    }
}

/// Has `live` hand its `cameras.list` and `recordings.days` requests to
/// `ctl`, answered on `runtime` because the engine thread that hands them over
/// must not wait. False if `live` has a handler already.
pub fn serve(
    ctl: &Arc<CtlCameras>,
    live: &vms_media::LiveSessions,
    runtime: tokio::runtime::Handle,
) -> bool {
    // Weak: `ctl` sends through the server that holds this handler.
    let ctl = Arc::downgrade(ctl);
    live.on_ctl_request(Box::new(move |session_id, request| {
        let Some(ctl) = ctl.upgrade() else {
            return false;
        };
        if !ctl.claims(request) {
            return false;
        }
        let (session_id, request) = (session_id.to_owned(), request.to_owned());
        runtime.spawn(async move { ctl.answer(&session_id, &request).await });
        true
    }))
}

/// The push that tells a client to list the cameras again.
pub const CHANGED: &str = r#"{"id":null,"type":"cameras.changed","v":1}"#;

fn error(id: &Value, code: &str, message: &str) -> String {
    json!({ "id": id, "type": "error", "v": 1, "code": code, "message": message }).to_string()
}

/// The page of `cameras` after the camera `after`, ordered by id, with at
/// most [`PAGE_SIZE`] cameras and [`PAGE_BUDGET`] bytes.
fn page(id: &Value, mut cameras: Vec<CtlCamera>, after: Option<Uuid>) -> String {
    cameras.sort_by_key(|c| c.id);
    let rest = cameras
        .into_iter()
        .filter(|c| after.is_none_or(|a| c.id > a))
        .collect::<Vec<_>>();
    let mut entries = Vec::new();
    let mut used = 0;
    for camera in &rest {
        let entry = entry(camera);
        let len = entry.to_string().len() + 1;
        if entries.len() == PAGE_SIZE || (!entries.is_empty() && used + len > PAGE_BUDGET) {
            break;
        }
        used += len;
        entries.push(entry);
    }
    let next = (entries.len() < rest.len()).then(|| rest[entries.len() - 1].id.to_string());
    json!({ "id": id, "type": "cameras", "v": 1, "cameras": entries, "next": next }).to_string()
}

fn entry(c: &CtlCamera) -> Value {
    json!({
        "id": c.id.to_string(),
        "name": cut(&c.name, MAX_NAME_CHARS),
        "groups": c.groups.iter().take(MAX_GROUPS).map(|g| cut(g, MAX_GROUP_CHARS)).collect::<Vec<_>>(),
        "state": c.state.as_str(),
        "has_sub": c.has_sub,
        "time_zone": c.time_zone,
        "enabled": c.enabled,
        "recording": c.recording,
    })
}

fn cut(s: &str, chars: usize) -> String {
    s.chars().take(chars).collect()
}

/// What a `cameras.changed` push is about: everything in the list but the
/// state and recording, which change too often to push.
fn fingerprint(cameras: &[CtlCamera]) -> u64 {
    let mut sorted = cameras.iter().collect::<Vec<_>>();
    sorted.sort_by_key(|c| c.id);
    let mut h = DefaultHasher::new();
    for c in sorted {
        (c.id, &c.name, &c.groups, c.has_sub, &c.time_zone, c.enabled).hash(&mut h);
    }
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use vms_media::SessionOwner;

    struct Fixed(Mutex<Vec<CtlCamera>>);

    #[async_trait::async_trait]
    impl CameraSource for Fixed {
        async fn cameras(&self) -> Result<Vec<CtlCamera>, VmsError> {
            Ok(self.0.lock().unwrap().clone())
        }
    }

    #[derive(Default)]
    struct Sent(Mutex<Vec<(String, String)>>);

    impl CtlSender for Sent {
        fn send(&self, session_id: &str, message: &str) {
            self.0
                .lock()
                .unwrap()
                .push((session_id.to_owned(), message.to_owned()));
        }
    }

    impl Sent {
        fn take(&self) -> Vec<String> {
            let mut s: Vec<String> = self.0.lock().unwrap().drain(..).map(|(id, _)| id).collect();
            s.sort();
            s
        }
    }

    fn camera(n: u128, name: &str) -> CtlCamera {
        CtlCamera {
            id: Uuid::from_u128(n),
            name: name.into(),
            groups: vec!["Outside".into()],
            state: CameraState::Online,
            has_sub: n.is_multiple_of(2),
            time_zone: "Europe/Berlin".into(),
            enabled: true,
            recording: n.is_multiple_of(3),
        }
    }

    fn owner(role: &str) -> SessionOwner {
        SessionOwner {
            user_id: Uuid::new_v4(),
            roles: vec![role.into()],
            sign_in: None,
            issued_at: None,
        }
    }

    fn setup(cameras: Vec<CtlCamera>) -> (CtlCameras, Arc<Fixed>, Arc<SessionRoles>, Arc<Sent>) {
        let source = Arc::new(Fixed(Mutex::new(cameras)));
        let roles = Arc::new(SessionRoles::default());
        let sent = Arc::new(Sent::default());
        let ctl = CtlCameras::new(source.clone(), roles.clone(), sent.clone());
        (ctl, source, roles, sent)
    }

    async fn list(ctl: &CtlCameras, session: &str, after: Value) -> Value {
        let request = json!({ "id": 7, "type": "cameras.list", "v": 1, "after": after });
        let reply = ctl
            .handle(session, request.to_string().as_bytes())
            .await
            .expect("cameras.list is answered");
        serde_json::from_str(&reply).unwrap()
    }

    #[tokio::test]
    async fn pages_follow_the_cursor_until_next_is_null() {
        let cameras: Vec<_> = (1..=120)
            .rev()
            .map(|n| camera(n, &format!("Cam {n}")))
            .collect();
        let (ctl, _, roles, _) = setup(cameras);
        roles.insert("s1", owner("viewer"));

        let mut seen = Vec::new();
        let mut after = Value::Null;
        let mut pages = 0;
        loop {
            let reply = list(&ctl, "s1", after).await;
            assert_eq!(
                (
                    reply["id"].clone(),
                    reply["type"].clone(),
                    reply["v"].clone()
                ),
                (json!(7), json!("cameras"), json!(1))
            );
            let page = reply["cameras"].as_array().unwrap();
            assert!(page.len() <= PAGE_SIZE);
            seen.extend(page.iter().map(|c| c["id"].as_str().unwrap().to_owned()));
            pages += 1;
            if reply["next"].is_null() {
                break;
            }
            assert_eq!(reply["next"], page.last().unwrap()["id"]);
            after = reply["next"].clone();
        }
        assert_eq!(pages, 3);
        let expected: Vec<_> = (1..=120).map(|n| Uuid::from_u128(n).to_string()).collect();
        assert_eq!(seen, expected);
    }

    #[tokio::test]
    async fn an_entry_carries_only_the_listed_fields() {
        let (ctl, _, roles, _) = setup(vec![camera(2, "Front door")]);
        roles.insert("s1", owner("viewer"));
        let reply = list(&ctl, "s1", Value::Null).await;
        assert_eq!(
            reply["cameras"][0],
            json!({
                "id": Uuid::from_u128(2).to_string(),
                "name": "Front door",
                "groups": ["Outside"],
                "state": "online",
                "has_sub": true,
                "time_zone": "Europe/Berlin",
                "enabled": true,
                "recording": false,
            })
        );
        assert_eq!(reply["next"], Value::Null);
    }

    #[tokio::test]
    async fn long_names_and_many_cameras_stay_under_the_message_limit() {
        let long = "n".repeat(1000);
        let mut cameras: Vec<_> = (1..=60).map(|n| camera(n, &long)).collect();
        for c in &mut cameras {
            c.groups = (0..40).map(|g| format!("{g}{}", "g".repeat(200))).collect();
        }
        let (ctl, _, roles, _) = setup(cameras);
        roles.insert("s1", owner("viewer"));
        let request = json!({ "id": 1, "type": "cameras.list", "v": 1, "after": null });
        let reply = ctl
            .handle("s1", request.to_string().as_bytes())
            .await
            .unwrap();
        assert!(reply.len() < 16 << 10, "{} bytes", reply.len());
        let reply: Value = serde_json::from_str(&reply).unwrap();
        let first = &reply["cameras"][0];
        assert_eq!(
            first["name"].as_str().unwrap().chars().count(),
            MAX_NAME_CHARS
        );
        assert_eq!(first["groups"].as_array().unwrap().len(), MAX_GROUPS);
        assert!(!reply["next"].is_null());
    }

    #[tokio::test]
    async fn sessions_without_live_view_or_an_owner_are_denied() {
        let (ctl, _, roles, _) = setup(vec![camera(1, "A")]);
        roles.insert("nobody", owner("no-such-role"));
        for session in ["nobody", "unknown-session"] {
            let reply = list(&ctl, session, Value::Null).await;
            assert_eq!(reply["type"], "error");
            assert_eq!(reply["code"], "denied");
            assert_eq!(reply["id"], 7);
            assert!(reply.get("cameras").is_none());
        }
        for role in ["viewer", "auditor", "operator", "admin"] {
            roles.insert(role, owner(role));
            let reply = list(&ctl, role, Value::Null).await;
            assert_eq!(reply["type"], "cameras", "{role}");
        }
    }

    async fn ask(ctl: &CtlCameras, m: Value) -> Option<Value> {
        let reply = ctl.handle("s1", m.to_string().as_bytes()).await;
        reply.map(|r| serde_json::from_str::<Value>(&r).unwrap())
    }

    #[tokio::test]
    async fn bad_requests_get_errors_and_other_types_are_left_alone() {
        let (ctl, _, roles, _) = setup(vec![camera(1, "A")]);
        roles.insert("s1", owner("viewer"));
        assert_eq!(
            ask(&ctl, json!({"id": 1, "type": "ping", "v": 1})).await,
            None
        );
        assert_eq!(ctl.handle("s1", b"not json").await, None);
        let bad_version = ask(&ctl, json!({"id": 1, "type": "cameras.list", "v": 2}))
            .await
            .unwrap();
        assert_eq!(
            (bad_version["code"].clone(), bad_version["id"].clone()),
            (json!("bad_version"), json!(1))
        );
        let bad_after = ask(
            &ctl,
            json!({"id": "a", "type": "cameras.list", "v": 1, "after": "x"}),
        )
        .await
        .unwrap();
        assert_eq!(
            (bad_after["code"].clone(), bad_after["id"].clone()),
            (json!("bad_message"), json!("a"))
        );
        let bad_id = ask(&ctl, json!({"id": [1], "type": "cameras.list", "v": 1}))
            .await
            .unwrap();
        assert_eq!(
            (bad_id["code"].clone(), bad_id["id"].clone()),
            (json!("bad_message"), Value::Null)
        );
        let no_after = ask(&ctl, json!({"id": 2, "type": "cameras.list", "v": 1}))
            .await
            .unwrap();
        assert_eq!(no_after["type"], "cameras");
    }

    #[tokio::test]
    async fn changes_to_the_list_are_pushed_once_to_sessions_that_may_see_it() {
        let (ctl, source, roles, sent) = setup(vec![camera(1, "A"), camera(2, "B")]);
        roles.insert("viewer", owner("viewer"));
        roles.insert("other", owner("operator"));
        roles.insert("nobody", owner("no-such-role"));
        list(&ctl, "viewer", Value::Null).await;

        // A session that never listed is told once; one that just did is not.
        ctl.changed().await;
        assert_eq!(sent.take(), ["nobody", "other"]);
        ctl.changed().await;
        assert!(sent.take().is_empty());

        // State and recording changes are not pushed.
        source.0.lock().unwrap()[0].state = CameraState::Offline;
        source.0.lock().unwrap()[0].recording = true;
        ctl.changed().await;
        assert!(sent.take().is_empty());

        // Renamed, regrouped, added, removed: each is pushed to those who may see cameras.
        let edits: [fn(&mut Vec<CtlCamera>); 7] = [
            |c| c[0].name = "A2".into(),
            |c| c[1].groups = vec!["Inside".into()],
            |c| c[1].time_zone = "America/New_York".into(),
            |c| c[0].enabled = false,
            |c| c[0].enabled = true,
            |c| c.push(camera(3, "C")),
            |c| {
                c.remove(0);
            },
        ];
        for edit in edits {
            edit(&mut source.0.lock().unwrap());
            ctl.changed().await;
            assert_eq!(sent.take(), ["other", "viewer"]);
        }

        // A role change that takes the list away is pushed; ended sessions are forgotten.
        roles.insert("other", owner("no-such-role"));
        roles.remove("viewer");
        ctl.changed().await;
        assert_eq!(sent.take(), ["other"]);
        assert!(!ctl.told.lock().unwrap().contains_key("viewer"));
        ctl.changed().await;
        assert!(sent.take().is_empty());
    }

    #[tokio::test]
    async fn the_push_is_the_agreed_message() {
        let (ctl, source, roles, sent) = setup(vec![camera(1, "A")]);
        roles.insert("s1", owner("viewer"));
        list(&ctl, "s1", Value::Null).await;
        source.0.lock().unwrap().clear();
        ctl.changed().await;
        let pushed = sent.0.lock().unwrap().clone();
        assert_eq!(pushed, [("s1".to_owned(), CHANGED.to_owned())]);
        let push: Value = serde_json::from_str(CHANGED).unwrap();
        assert_eq!(push, json!({"id": null, "type": "cameras.changed", "v": 1}));
    }

    #[tokio::test]
    async fn replies_from_the_database_mark_disabled_cameras_and_never_carry_urls_credentials_or_hosts(
    ) {
        use sea_orm_migration::MigratorTrait;
        use vms_db::entities::camera::{LiveViewStream, MotionDetectionMode, RingBufferStorage};
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        vms_db::Migrator::up(&db, None).await.unwrap();
        let repo = vms_db::CameraRepo::new(db, vms_db::Crypto::from_key([7u8; 32]));
        let create = |name: &str, enabled: bool| vms_db::repos::camera::CreateCamera {
            name: name.into(),
            description: Some("by the hidden-host gate".into()),
            rtsp_url: "rtsp://cam-user:cam-pass@hidden-host.lan:554/main".into(),
            sub_rtsp_url: Some("rtsp://hidden-host.lan:554/sub".into()),
            manufacturer: None,
            model: None,
            username: Some("cam-user".into()),
            password: Some("cam-pass".into()),
            extra_config: json!({"onvif_url": "http://hidden-host.lan/onvif"}),
            ring_buffer_duration_secs: 0,
            ring_buffer_storage: RingBufferStorage::Memory,
            enabled,
            motion_detection_enabled: false,
            thumbnails_enabled: false,
            live_view_stream: LiveViewStream::Sub,
            motion_detection_mode: MotionDetectionMode::Keyframes,
            groups: vec!["Yard".into()],
        };
        let gate = repo.create(create("Gate", true)).await.unwrap();
        let old = repo.create(create("Old gate", false)).await.unwrap();
        let source = Arc::new(RepoCameras {
            repo,
            status: Arc::new(|_| vms_media::CameraStatus {
                live: true,
                ..Default::default()
            }),
            default_timezone: "Europe/Berlin".into(),
            recording: Arc::new(|_| true),
        });
        let roles = Arc::new(SessionRoles::default());
        roles.insert("s1", owner("admin"));
        let ctl = CtlCameras::new(source, roles, Arc::new(Sent::default()));

        let request = json!({ "id": 7, "type": "cameras.list", "v": 1, "after": null });
        let reply = ctl
            .handle("s1", request.to_string().as_bytes())
            .await
            .unwrap();
        for secret in [
            "rtsp",
            "hidden-host",
            "cam-user",
            "cam-pass",
            "onvif",
            "554",
        ] {
            assert!(!reply.contains(secret), "{secret} in {reply}");
        }
        let reply: Value = serde_json::from_str(&reply).unwrap();
        let entry = |c: &vms_db::entities::camera::Model, enabled: bool| {
            json!({
                "id": c.id.to_string(),
                "name": c.name,
                "groups": ["Yard"],
                "state": if enabled { "online" } else { "unknown" },
                "has_sub": true,
                "time_zone": "Europe/Berlin",
                "enabled": enabled,
                "recording": enabled,
            })
        };
        let mut want = vec![(gate.id, entry(&gate, true)), (old.id, entry(&old, false))];
        want.sort_by_key(|(id, _)| *id);
        assert_eq!(
            reply["cameras"],
            Value::Array(want.into_iter().map(|(_, e)| e).collect())
        );
    }

    #[test]
    fn state_follows_the_camera_status() {
        let mut status = vms_media::CameraStatus::default();
        assert_eq!(state_of(&status), CameraState::Unknown);
        status.down_since = Some(chrono::Utc::now());
        assert_eq!(state_of(&status), CameraState::Offline);
        status.live = true;
        status.down_since = None;
        assert_eq!(state_of(&status), CameraState::Online);
    }

    /// Every camera is in UTC, with no recordings.
    struct NoDays;

    #[async_trait::async_trait]
    impl crate::ctl_recordings::DaySource for NoDays {
        async fn time_zone(&self, _: Uuid) -> Result<Option<String>, VmsError> {
            Ok(Some("UTC".into()))
        }
        async fn days(
            &self,
            _: Uuid,
            _: chrono::NaiveDate,
            _: chrono::NaiveDate,
        ) -> Result<Vec<crate::ctl_recordings::RecordedDay>, VmsError> {
            Ok(Vec::new())
        }
        async fn earliest(&self, _: Uuid) -> Result<Option<i64>, VmsError> {
            Ok(None)
        }
        async fn ranges(
            &self,
            _: Uuid,
            _: i64,
            _: i64,
        ) -> Result<crate::ctl_recordings::Recorded, VmsError> {
            Ok(Default::default())
        }
    }

    /// Through a real WebRTC session: the list is asked for and answered on
    /// `ctl`, a change is pushed, recording days are answered, a session
    /// without live.view is denied, and other types still get `unsupported`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_list_and_the_push_go_over_a_sessions_ctl_channel() {
        use reeflow::{TestViewer, ViewerEvent};
        use std::time::Duration;

        let live = Arc::new(
            vms_media::LiveSessions::without_cameras(
                "127.0.0.1:0".parse().unwrap(),
                Duration::from_secs(10),
            )
            .await
            .unwrap(),
        );
        let roles = Arc::new(SessionRoles::default());
        roles.insert("s-viewer", owner("viewer"));
        roles.insert("s-none", owner("nobody"));
        let source = Arc::new(Fixed(Mutex::new(vec![camera(1, "Gate")])));
        let recordings = Arc::new(crate::ctl_recordings::CtlRecordings::new(
            Arc::new(NoDays),
            roles.clone(),
        ));
        let ctl = Arc::new(
            CtlCameras::new(source.clone(), roles, live.clone()).with_recordings(recordings),
        );
        assert!(serve(&ctl, &live, tokio::runtime::Handle::current()));
        assert!(!serve(&ctl, &live, tokio::runtime::Handle::current()));

        let next = |rx: &std::sync::mpsc::Receiver<ViewerEvent>,
                    want: &dyn Fn(&ViewerEvent) -> bool| loop {
            let event = rx
                .recv_timeout(Duration::from_secs(15))
                .expect("no event within 15 s");
            if want(&event) {
                return event;
            }
        };
        let reply = |kind: &'static str, id: u32| move |e: &ViewerEvent| matches!(e, ViewerEvent::Reply(r) if r.kind == kind && r.request == id);
        let mut viewers = Vec::new();
        for session in ["s-viewer", "s-none"] {
            let (tx, rx) = std::sync::mpsc::channel();
            let viewer = TestViewer::new(vms_media::engine::running().unwrap(), 1, move |e| {
                let _ = tx.send(e);
            })
            .unwrap();
            let vms_media::Offered::Answer(sdp) = live
                .offer(session, viewer.offer().to_owned(), Vec::new(), None)
                .await
            else {
                panic!("{session}: not answered");
            };
            viewer.answer(&sdp).unwrap();
            next(&rx, &|e| matches!(e, ViewerEvent::Ready));
            viewers.push((viewer, rx));
        }
        let (viewer, rx) = &viewers[0];
        viewer
            .ctl(r#"{"id":1,"type":"cameras.list","v":1,"after":null}"#)
            .unwrap();
        next(rx, &reply("cameras", 1));

        source.0.lock().unwrap()[0].name = "Back gate".into();
        ctl.changed().await;
        next(rx, &reply("cameras.changed", 0));

        viewer.ctl(r#"{"id":2,"type":"other","v":1}"#).unwrap();
        next(rx, &reply("unsupported", 2));

        let days = format!(
            r#"{{"id":4,"type":"recordings.days","v":1,"camera":"{}"}}"#,
            Uuid::from_u128(1)
        );
        viewer.ctl(&days).unwrap();
        next(rx, &reply("recordings.days", 4));
        let ranges = format!(
            r#"{{"id":5,"type":"recordings.ranges","v":1,"camera":"{}","from":0,"to":3600000000}}"#,
            Uuid::from_u128(1)
        );
        viewer.ctl(&ranges).unwrap();
        next(rx, &reply("recordings.ranges", 5));

        let (denied, rx) = &viewers[1];
        denied
            .ctl(r#"{"id":3,"type":"cameras.list","v":1}"#)
            .unwrap();
        let ViewerEvent::Reply(r) = next(rx, &reply("error", 3)) else {
            unreachable!()
        };
        assert_eq!(r.code.as_deref(), Some("denied"));
        drop(viewers);
    }
}
