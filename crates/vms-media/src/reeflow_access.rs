//! What WebRTC sessions on reeflow may do besides live, and what they may
//! read. Sessions are only checked by their site token today, so every
//! session may play and talk; [`SessionAccess`] is where a per-session
//! capability plugs in.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

use reeflow::{PlayEvent, PlayEventKind, PlayKind, TalkEvent, TalkEventKind, Who, WhoKind};
use uuid::Uuid;
use vms_core::{AuditEntry, AuditOutcome, AuditSink};

/// Decides what a session may do, by the Coordinator's session id.
pub trait SessionAccess: Send + Sync {
    fn may_play(&self, session_id: Option<&str>, camera: &str) -> bool;
    fn may_talk(&self, session_id: Option<&str>, camera: &str) -> bool;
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

/// Logs every playback step.
pub(crate) fn play_event(event: &PlayEvent) {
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
}

fn kind_name(kind: PlayKind) -> &'static str {
    match kind {
        PlayKind::Index => "index",
        PlayKind::Frames => "frames",
        PlayKind::Still => "still",
    }
}

/// The talk host: asks [`SessionAccess`], names the holder by session id,
/// and sends every talk start, stop and refusal to the audit log in order.
pub(crate) struct TalkGate {
    access: Arc<dyn SessionAccess>,
    audit: tokio::sync::mpsc::UnboundedSender<AuditEntry>,
}

impl TalkGate {
    /// Starts the task on the current runtime that writes the entries to
    /// `audit`.
    pub(crate) fn new(access: Arc<dyn SessionAccess>, audit: Arc<dyn AuditSink>) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<AuditEntry>();
        tokio::spawn(async move {
            while let Some(entry) = rx.recv().await {
                if let Err(e) = audit.record(entry).await {
                    tracing::error!(error = %e, "Cannot write a talk audit entry");
                }
            }
        });
        Self { access, audit: tx }
    }

    /// The holder's label when the session may talk to `camera`.
    pub(crate) fn permit(&self, who: &Who, camera: &str) -> Option<String> {
        let session = talker_session(who);
        self.access
            .may_talk(session.as_deref(), camera)
            .then(|| session.unwrap_or_else(|| "a viewer".into()))
    }

    pub(crate) fn event(&self, event: &TalkEvent) {
        if let Some(entry) = talk_audit(event) {
            let _ = self.audit.send(entry);
        }
    }
}

/// The audit entry for a talk event; none for a request, which a grant or
/// refusal follows.
fn talk_audit(event: &TalkEvent) -> Option<AuditEntry> {
    let (action, outcome) = match event.kind {
        TalkEventKind::Granted => ("talk.start", AuditOutcome::Success),
        TalkEventKind::Ended => ("talk.stop", AuditOutcome::Success),
        TalkEventKind::Denied => ("talk.start", AuditOutcome::Denied),
        TalkEventKind::Requested => return None,
    };
    let session = event.who.as_ref().and_then(talker_session);
    Some(AuditEntry {
        id: Uuid::new_v4(),
        occurred_at: chrono::Utc::now(),
        actor_id: None,
        actor_name: session.clone(),
        actor_role: None,
        client_addr: None,
        action: action.into(),
        resource_type: "camera".into(),
        resource_id: Some(event.camera.clone()),
        outcome,
        metadata: serde_json::json!({ "session_id": session, "reason": event.why }),
    })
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
        let gate = TalkGate::new(Arc::new(OnlyCam1), kept.clone());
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

    #[test]
    fn any_session_may_play_and_talk() {
        let camera = Uuid::new_v4().to_string();
        assert!(play_permit(&AnySession, &webrtc("s1"), &camera));
        assert!(!play_permit(&OnlyCam1, &webrtc("s1"), &camera));
        assert!(AnySession.may_talk(Some("s1"), "cam"));
    }
}
