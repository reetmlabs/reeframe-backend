//! What WebRTC sessions on reeflow may do besides live, and what they may
//! read. Every session is held to the role of the user who opened it, from
//! the API sign-in or the Coordinator's site token, through
//! [`SessionRoles`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use reeflow::{PlayEvent, PlayEventKind, PlayKind, TalkEvent, TalkEventKind, Who, WhoKind};
use uuid::Uuid;
use vms_core::{AuditEntry, AuditOutcome, AuditSink};

/// Decides what a session may do, by its session id.
pub trait SessionAccess: Send + Sync {
    fn may_play(&self, session_id: Option<&str>, camera: &str) -> bool;
    fn may_talk(&self, session_id: Option<&str>, camera: &str) -> bool;
    /// The session ended or was closed.
    fn left(&self, _session_id: &str) {}
}

/// Who opened a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOwner {
    pub user_id: Uuid,
    pub roles: Vec<String>,
    /// The sign-in whose token opened it, for local tokens.
    pub sign_in: Option<Uuid>,
    /// When the token that opened it was issued, in Unix seconds.
    pub issued_at: Option<i64>,
}

/// The sessions by session id, held to their owner's role: playback needs
/// `recordings.read` and talk-back `talk`. A session not listed may do both;
/// the WebRTC hosts list every session before offering it.
#[derive(Default)]
pub struct SessionRoles {
    by_session: Mutex<HashMap<String, SessionOwner>>,
}

impl SessionRoles {
    pub fn insert(&self, session_id: &str, owner: SessionOwner) {
        self.by_session
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), owner);
    }

    pub fn owner(&self, session_id: &str) -> Option<SessionOwner> {
        self.by_session.lock().unwrap().get(session_id).cloned()
    }

    /// Every listed session and its owner.
    pub fn sessions(&self) -> HashMap<String, SessionOwner> {
        self.by_session.lock().unwrap().clone()
    }

    /// The sessions `user_id` opened.
    pub fn sessions_of(&self, user_id: Uuid) -> Vec<String> {
        self.by_session
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, o)| o.user_id == user_id)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// The sessions opened with tokens of `sign_in`.
    pub fn sessions_of_sign_in(&self, sign_in: Uuid) -> Vec<String> {
        self.by_session
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, o)| o.sign_in == Some(sign_in))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// The sessions of `user_id` opened with a token issued at or before
    /// `revoked_at`, or with a token of unknown age.
    pub fn sessions_revoked_by(&self, user_id: Uuid, revoked_at: i64) -> Vec<String> {
        self.by_session
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, o)| o.user_id == user_id && o.issued_at.is_none_or(|i| i <= revoked_at))
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn remove(&self, session_id: &str) {
        self.by_session.lock().unwrap().remove(session_id);
    }

    fn may(&self, session_id: Option<&str>, permission: vms_core::rbac::Permission) -> bool {
        match session_id.and_then(|s| self.owner(s)) {
            Some(owner) => vms_core::rbac::roles_can(&owner.roles, permission),
            None => true,
        }
    }
}

impl SessionAccess for SessionRoles {
    fn may_play(&self, session_id: Option<&str>, _: &str) -> bool {
        self.may(session_id, vms_core::rbac::Permission::RecordingsRead)
    }

    fn may_talk(&self, session_id: Option<&str>, _: &str) -> bool {
        self.may(session_id, vms_core::rbac::Permission::Talk)
    }

    fn left(&self, session_id: &str) {
        self.remove(session_id);
    }
}

/// Lets every session play and talk: the site token was checked when the
/// session was offered.
pub struct AnySession;

/// Who decides what sessions may do, and where talk is audited.
#[derive(Clone)]
pub struct LiveHosts {
    pub access: Arc<dyn SessionAccess>,
    pub audit: Arc<dyn AuditSink>,
}

impl SessionAccess for AnySession {
    fn may_play(&self, _: Option<&str>, _: &str) -> bool {
        true
    }

    fn may_talk(&self, _: Option<&str>, _: &str) -> bool {
        true
    }
}

/// Whether the session may have this playback request.
pub(crate) fn play_permit(access: &dyn SessionAccess, who: &Who, camera: &str) -> bool {
    access.may_play(session_id(who), camera)
}

/// Who a WebRTC session is, from the site token it was offered with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Viewer {
    pub user_id: Option<Uuid>,
    pub name: String,
    pub role: Option<String>,
}

/// The viewers of the answered sessions, and the activity log writer for
/// what they do: one entry when a session starts, one per camera a session
/// plays back (not per request), and every talk start, stop and refusal.
pub(crate) struct Viewers {
    by_session: Mutex<HashMap<String, Viewer>>,
    /// The (session, camera) pairs whose playback is logged already.
    playing: Mutex<HashSet<(String, String)>>,
    audit: tokio::sync::mpsc::UnboundedSender<AuditEntry>,
}

impl Viewers {
    /// Starts the task on the current runtime that writes the entries to
    /// `audit`, in order.
    pub(crate) fn new(audit: Arc<dyn AuditSink>) -> Arc<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<AuditEntry>();
        tokio::spawn(async move {
            while let Some(entry) = rx.recv().await {
                if let Err(e) = audit.record(entry).await {
                    tracing::error!(error = %e, "Cannot write a viewing activity log entry");
                }
            }
        });
        Self::with_sender(tx)
    }

    /// Viewers whose entries go nowhere, for tests of the signaling.
    pub(crate) fn unlogged() -> Arc<Self> {
        Self::with_sender(tokio::sync::mpsc::unbounded_channel().0)
    }

    fn with_sender(audit: tokio::sync::mpsc::UnboundedSender<AuditEntry>) -> Arc<Self> {
        Arc::new(Self {
            by_session: Mutex::default(),
            playing: Mutex::default(),
            audit,
        })
    }

    /// A session was answered; logs its start.
    pub(crate) fn joined(&self, session: &str, viewer: Option<Viewer>) {
        if let Some(v) = viewer {
            self.by_session
                .lock()
                .unwrap()
                .insert(session.to_owned(), v);
        }
        let mut entry = self.entry("live.session_start", Some(session), AuditOutcome::Success);
        entry.resource_type = "session".into();
        entry.resource_id = Some(session.to_owned());
        self.write(entry);
    }

    /// A session ended or was closed.
    pub(crate) fn left(&self, session: &str) {
        self.by_session.lock().unwrap().remove(session);
        self.playing.lock().unwrap().retain(|(s, _)| s != session);
    }

    /// Logs every playback step, and the first frames a session plays of a
    /// camera to the activity log.
    pub(crate) fn play_event(&self, event: &PlayEvent) {
        let session = event.who.as_ref().and_then(session_id);
        let (camera, kind) = match &event.request {
            Some(r) => (r.camera.as_str(), kind_name(r.kind)),
            None => ("", ""),
        };
        let why = event.why.as_deref().unwrap_or("");
        match event.kind {
            PlayEventKind::Granted => {
                tracing::info!(session = ?session, camera, kind, "Playback granted");
            }
            PlayEventKind::Denied => {
                tracing::warn!(session = ?session, camera, kind, why, "Playback denied");
            }
            PlayEventKind::Ended => {
                tracing::info!(session = ?session, camera, kind, frames = event.frames, bytes = event.bytes, why, "Playback ended");
            }
            PlayEventKind::Requested => {}
        }
        let Some(request) = &event.request else {
            return;
        };
        let outcome = match event.kind {
            PlayEventKind::Granted if request.kind == PlayKind::Frames => AuditOutcome::Success,
            PlayEventKind::Denied => AuditOutcome::Denied,
            _ => return,
        };
        if outcome == AuditOutcome::Success {
            let key = (session.unwrap_or("").to_owned(), request.camera.clone());
            if !self.playing.lock().unwrap().insert(key) {
                return;
            }
        }
        let mut entry = self.entry("playback.view", session, outcome);
        entry.resource_id = Some(request.camera.clone());
        entry.metadata = serde_json::json!({
            "from": rfc3339(request.from_us),
            "to": rfc3339(request.to_us),
            "via": "webrtc",
            "session_id": session,
            "reason": event.why,
        });
        self.write(entry);
    }

    /// An entry by the session's viewer, or by the session id when the
    /// viewer isn't known, about a camera.
    fn entry(&self, action: &str, session: Option<&str>, outcome: AuditOutcome) -> AuditEntry {
        let viewer = session.and_then(|s| self.by_session.lock().unwrap().get(s).cloned());
        AuditEntry {
            id: Uuid::new_v4(),
            occurred_at: chrono::Utc::now(),
            actor_id: viewer.as_ref().and_then(|v| v.user_id),
            actor_name: viewer
                .as_ref()
                .map(|v| v.name.clone())
                .or_else(|| session.map(str::to_owned)),
            actor_role: viewer.and_then(|v| v.role),
            client_addr: None,
            action: action.into(),
            resource_type: "camera".into(),
            resource_id: None,
            resource_name: None,
            outcome,
            metadata: serde_json::json!({ "session_id": session }),
        }
    }

    fn write(&self, entry: AuditEntry) {
        let _ = self.audit.send(entry);
    }
}

fn rfc3339(us: i64) -> Option<String> {
    chrono::DateTime::from_timestamp_micros(us).map(|t| t.to_rfc3339())
}

fn kind_name(kind: PlayKind) -> &'static str {
    match kind {
        PlayKind::Index => "index",
        PlayKind::Frames => "frames",
        PlayKind::Still => "still",
    }
}

/// The talk host: asks [`SessionAccess`], names the holder by session id,
/// and sends every talk start, stop and refusal to the activity log.
pub(crate) struct TalkGate {
    access: Arc<dyn SessionAccess>,
    viewers: Arc<Viewers>,
}

impl TalkGate {
    pub(crate) fn new(access: Arc<dyn SessionAccess>, viewers: Arc<Viewers>) -> Self {
        Self { access, viewers }
    }

    /// The holder's label when the session may talk to `camera`.
    pub(crate) fn permit(&self, who: &Who, camera: &str) -> Option<String> {
        let session = talker_session(who);
        self.access
            .may_talk(session.as_deref(), camera)
            .then(|| session.unwrap_or_else(|| "a viewer".into()))
    }

    pub(crate) fn event(&self, event: &TalkEvent) {
        let (action, outcome) = match event.kind {
            TalkEventKind::Granted => ("talk.start", AuditOutcome::Success),
            TalkEventKind::Ended => ("talk.stop", AuditOutcome::Success),
            TalkEventKind::Denied => ("talk.start", AuditOutcome::Denied),
            TalkEventKind::Requested => return,
        };
        let session = event.who.as_ref().and_then(talker_session);
        let mut entry = self.viewers.entry(action, session.as_deref(), outcome);
        entry.resource_id = Some(event.camera.clone());
        entry.metadata = serde_json::json!({ "session_id": session, "reason": event.why });
        self.viewers.write(entry);
    }
}

/// The WebRTC session id, or the RTSP Digest user.
fn talker_session(who: &Who) -> Option<String> {
    match who.kind {
        WhoKind::WebRtc => who.session_id.clone(),
        WhoKind::Rtsp => who.user.clone(),
    }
}

fn session_id(who: &Who) -> Option<&str> {
    match who.kind {
        WhoKind::WebRtc => who.session_id.as_deref(),
        WhoKind::Rtsp => None,
    }
}

/// Every camera's Chunks by start time, kept from the recordings table and
/// the chunk events, so playback finds them without a database query.
pub struct ChunkCatalog {
    recording_dir: PathBuf,
    chunks: RwLock<HashMap<Uuid, BTreeMap<SystemTime, PathBuf>>>,
}

impl ChunkCatalog {
    pub fn new(recording_dir: &Path) -> Self {
        Self {
            recording_dir: recording_dir.to_path_buf(),
            chunks: RwLock::new(HashMap::new()),
        }
    }

    /// Adds a Chunk; a relative path is under the recording dir.
    pub fn insert(&self, camera_id: Uuid, path: &str, started: SystemTime) {
        let path = self.recording_dir.join(path);
        self.chunks
            .write()
            .unwrap()
            .entry(camera_id)
            .or_default()
            .insert(started, path);
    }

    pub fn remove(&self, camera_id: Uuid, path: &str) {
        let path = self.recording_dir.join(path);
        if let Some(chunks) = self.chunks.write().unwrap().get_mut(&camera_id) {
            chunks.retain(|_, p| *p != path);
        }
    }

    /// The Chunks that start within the range (Unix microseconds), and the
    /// one before, which may run into it. Files deleted since are left out.
    pub(crate) fn chunks(&self, camera: &str, from_us: i64, to_us: i64) -> Vec<reeflow::Chunk> {
        let Ok(camera_id) = camera.parse::<Uuid>() else {
            return Vec::new();
        };
        if from_us > to_us {
            return Vec::new();
        }
        let (from, to) = (unix(from_us), unix(to_us));
        let chunks = self.chunks.read().unwrap();
        let Some(chunks) = chunks.get(&camera_id) else {
            return Vec::new();
        };
        let before = chunks.range(..from).next_back();
        before
            .into_iter()
            .chain(chunks.range(from..=to))
            .filter(|(_, path)| path.exists())
            .map(|(started, path)| reeflow::Chunk {
                path: path.clone(),
                started_us: unix_us(*started),
            })
            .collect()
    }
}

fn unix(us: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_micros(u64::try_from(us).unwrap_or(0))
}

fn unix_us(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_revocation_covers_the_users_sessions_from_tokens_issued_until_then() {
        let roles = SessionRoles::default();
        let user = Uuid::new_v4();
        let owner = |user_id, issued_at| SessionOwner {
            user_id,
            roles: vec!["viewer".into()],
            sign_in: None,
            issued_at,
        };
        roles.insert("older", owner(user, Some(99)));
        roles.insert("tie", owner(user, Some(100)));
        roles.insert("newer", owner(user, Some(101)));
        roles.insert("api-key", owner(user, None));
        roles.insert("other-user", owner(Uuid::new_v4(), Some(50)));

        let mut revoked = roles.sessions_revoked_by(user, 100);
        revoked.sort();
        assert_eq!(revoked, ["api-key", "older", "tie"]);
    }

    #[test]
    fn sessions_follow_their_owners_role_and_unlisted_ones_pass() {
        let roles = SessionRoles::default();
        let device = Uuid::new_v4();
        let owner = |role: &str| SessionOwner {
            user_id: Uuid::nil(),
            roles: vec![role.into()],
            sign_in: (role == "viewer").then_some(device),
            issued_at: None,
        };
        roles.insert("viewer", owner("viewer"));
        roles.insert("operator", owner("operator"));
        assert!(roles.may_play(Some("viewer"), "cam"));
        assert!(!roles.may_talk(Some("viewer"), "cam"));
        roles.insert("auditor", owner("auditor"));
        assert!(!roles.may_talk(Some("auditor"), "cam"));
        assert!(roles.may_talk(Some("operator"), "cam"));
        assert!(roles.may_talk(Some("coordinator-session"), "cam"));
        assert!(roles.may_talk(None, "cam"));
        roles.insert("unknown", owner("nobody"));
        assert!(!roles.may_play(Some("unknown"), "cam"));
        assert_eq!(roles.sessions_of(Uuid::nil()).len(), 4);
        assert!(roles.sessions_of(Uuid::new_v4()).is_empty());
        assert_eq!(roles.sessions_of_sign_in(device), vec!["viewer".to_owned()]);
        roles.left("viewer");
        assert_eq!(roles.owner("viewer"), None);
    }

    #[test]
    fn the_catalog_gives_the_chunks_of_the_range_and_the_one_running_into_it() {
        let dir = std::env::temp_dir().join(format!("catalog-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let catalog = ChunkCatalog::new(&dir);
        let cam = Uuid::new_v4();
        let t = |s| SystemTime::UNIX_EPOCH + Duration::from_secs(s);
        for (name, start) in [
            ("a.mp4", 100),
            ("b.mp4", 104),
            ("c.mp4", 108),
            ("d.mp4", 112),
        ] {
            std::fs::write(dir.join(name), b"x").unwrap();
            catalog.insert(cam, name, t(start));
        }
        let names = |from: i64, to: i64| {
            catalog
                .chunks(&cam.to_string(), from * 1_000_000, to * 1_000_000)
                .into_iter()
                .map(|c| c.path.file_name().unwrap().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(names(105, 109), ["b.mp4", "c.mp4"]);
        assert_eq!(names(90, 100), ["a.mp4"]);
        assert_eq!(
            catalog.chunks(&cam.to_string(), 90_000_000, 100_000_000)[0].started_us,
            100_000_000
        );

        std::fs::remove_file(dir.join("b.mp4")).unwrap();
        catalog.remove(cam, "c.mp4");
        assert_eq!(names(105, 113), ["d.mp4"]);
        assert!(catalog.chunks("not-a-camera", 0, 200_000_000).is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Keeps the entries it is given.
    #[derive(Default)]
    struct Kept(std::sync::Mutex<Vec<AuditEntry>>);

    #[async_trait::async_trait]
    impl AuditSink for Kept {
        async fn record(&self, entry: AuditEntry) -> Result<(), vms_core::VmsError> {
            self.0.lock().unwrap().push(entry);
            Ok(())
        }

        fn sink_name(&self) -> &'static str {
            "kept"
        }
    }

    /// Refuses every camera but `cam1`.
    struct OnlyCam1;

    impl SessionAccess for OnlyCam1 {
        fn may_play(&self, _: Option<&str>, _: &str) -> bool {
            false
        }

        fn may_talk(&self, _: Option<&str>, camera: &str) -> bool {
            camera == "cam1"
        }
    }

    fn webrtc(session: &str) -> Who {
        Who {
            kind: WhoKind::WebRtc,
            id: 7,
            session_id: Some(session.into()),
            user: None,
        }
    }

    fn talk(kind: TalkEventKind, camera: &str, why: Option<&str>) -> TalkEvent {
        TalkEvent {
            kind,
            who: Some(webrtc("s1")),
            camera: camera.into(),
            why: why.map(str::to_owned),
        }
    }

    #[tokio::test]
    async fn talk_follows_the_session_access_and_every_start_and_stop_is_audited() {
        let kept = Arc::new(Kept::default());
        let gate = TalkGate::new(Arc::new(OnlyCam1), Viewers::new(kept.clone()));
        let who = webrtc("s1");
        assert_eq!(gate.permit(&who, "cam1").as_deref(), Some("s1"));
        assert_eq!(gate.permit(&who, "cam2"), None);

        gate.event(&talk(TalkEventKind::Requested, "cam1", None));
        gate.event(&talk(TalkEventKind::Granted, "cam1", None));
        gate.event(&talk(TalkEventKind::Ended, "cam1", Some("idle")));
        gate.event(&talk(TalkEventKind::Denied, "cam2", Some("permission")));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while kept.0.lock().unwrap().len() < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let entries = kept.0.lock().unwrap();
        let seen: Vec<_> = entries
            .iter()
            .map(|e| {
                (
                    e.action.as_str(),
                    e.resource_id.as_deref().unwrap(),
                    e.outcome.clone(),
                    e.metadata["reason"].as_str().map(str::to_owned),
                )
            })
            .collect();
        assert_eq!(
            seen,
            [
                ("talk.start", "cam1", AuditOutcome::Success, None),
                (
                    "talk.stop",
                    "cam1",
                    AuditOutcome::Success,
                    Some("idle".into())
                ),
                (
                    "talk.start",
                    "cam2",
                    AuditOutcome::Denied,
                    Some("permission".into())
                ),
            ]
        );
        assert!(entries
            .iter()
            .all(|e| e.actor_name.as_deref() == Some("s1") && e.resource_type == "camera"));
    }

    fn play(kind: PlayEventKind, play: PlayKind, session: &str, camera: &str) -> PlayEvent {
        PlayEvent {
            kind,
            who: Some(webrtc(session)),
            request: Some(reeflow::PlayRequest {
                kind: play,
                camera: camera.into(),
                from_us: 1_766_000_000_000_000,
                to_us: 1_766_000_060_000_000,
            }),
            why: None,
            frames: 0,
            bytes: 0,
        }
    }

    #[tokio::test]
    async fn a_session_is_logged_once_and_its_playback_once_per_camera() {
        let kept = Arc::new(Kept::default());
        let viewers = Viewers::new(kept.clone());
        let alice = Viewer {
            user_id: Some(Uuid::new_v4()),
            name: "alice".into(),
            role: Some("operator".into()),
        };
        viewers.joined("s1", Some(alice.clone()));
        for _ in 0..3 {
            viewers.play_event(&play(
                PlayEventKind::Requested,
                PlayKind::Frames,
                "s1",
                "cam1",
            ));
            viewers.play_event(&play(PlayEventKind::Granted, PlayKind::Index, "s1", "cam1"));
            viewers.play_event(&play(
                PlayEventKind::Granted,
                PlayKind::Frames,
                "s1",
                "cam1",
            ));
        }
        viewers.play_event(&play(
            PlayEventKind::Granted,
            PlayKind::Frames,
            "s1",
            "cam2",
        ));
        viewers.left("s1");
        viewers.play_event(&play(
            PlayEventKind::Granted,
            PlayKind::Frames,
            "s1",
            "cam1",
        ));
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while kept.0.lock().unwrap().len() < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let entries = kept.0.lock().unwrap();
        let seen: Vec<_> = entries
            .iter()
            .map(|e| {
                (
                    e.action.as_str(),
                    e.resource_id.as_deref().unwrap(),
                    e.actor_name.as_deref().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            seen,
            [
                ("live.session_start", "s1", "alice"),
                ("playback.view", "cam1", "alice"),
                ("playback.view", "cam2", "alice"),
                // After the session left, its viewer is unknown.
                ("playback.view", "cam1", "s1"),
            ]
        );
        assert_eq!(entries[1].actor_id, alice.user_id);
        assert_eq!(entries[1].actor_role.as_deref(), Some("operator"));
        assert_eq!(entries[1].metadata["via"], "webrtc");
        assert!(entries[1].metadata["from"]
            .as_str()
            .unwrap()
            .starts_with("2025-12-17"));
    }

    #[test]
    fn any_session_may_play_and_talk() {
        let camera = Uuid::new_v4().to_string();
        assert!(play_permit(&AnySession, &webrtc("s1"), &camera));
        assert!(!play_permit(&OnlyCam1, &webrtc("s1"), &camera));
        assert!(AnySession.may_talk(Some("s1"), "cam"));
    }
}
