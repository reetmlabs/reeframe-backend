//! WebRTC sessions requested by the Coordinator over the control channel.
//!
//! Sessions run on reeflow's WebRTC server, which vms-media runs: the client
//! picks cameras over the `ctl` DataChannel, and this crate checks the site
//! token and relays the signaling. The Coordinator relays a client's offer as
//! `session_offer`; the [`SessionManager`] answers with `session_answer`,
//! passes on trickled candidates and closes the session on `session_close`.
//! Another `session_offer` for one of its running sessions is an ICE restart,
//! answered with `session_answer` too; a refused one leaves the session
//! running and gets `session_error`.
//! Sessions do not depend on the control connection, so a reconnect leaves
//! them running. The same server also runs the sessions the API opens; only
//! the Coordinator's own are reported to it.

mod reeflow;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use reeframe_protocol::{session_error, IceServer, Message};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use vms_core::AuthProvider;

/// `session_error` codes for ICE restarts, beside the protocol's own.
pub mod restart_error {
    /// The site token names another user than the one who opened the session.
    pub const FORBIDDEN: &str = "forbidden";
    /// The session is still being answered, or restarted already.
    pub const RESTART_IN_PROGRESS: &str = "restart_in_progress";
    /// The session ended.
    pub const NOT_FOUND: &str = "not_found";
}

/// The reeflow WebRTC sessions, run by vms-media.
pub type Reeflow = Arc<vms_media::LiveSessions>;

/// Runs the WebRTC sessions of this backend. Cheap to clone.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

struct Inner {
    /// Verifies `site_token`; the Coordinator JWKS provider in production.
    verifier: Arc<dyn AuthProvider>,
    /// Messages for the Coordinator, sent over whatever control connection
    /// is up.
    outbound: mpsc::UnboundedSender<Message>,
    live: Reeflow,
    /// Who opened each session, which its talk and playback are held to.
    roles: Arc<vms_media::SessionRoles>,
    /// The Coordinator's sessions, offered or answered.
    mine: Mutex<HashSet<String>>,
}

impl SessionManager {
    pub fn new(
        verifier: Arc<dyn AuthProvider>,
        outbound: mpsc::UnboundedSender<Message>,
        live: Reeflow,
        roles: Arc<vms_media::SessionRoles>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                verifier,
                outbound,
                live,
                roles,
                mine: Mutex::default(),
            }),
        }
    }

    /// Number of sessions, including those still being set up.
    pub fn session_count(&self) -> usize {
        self.inner.live.sessions()
    }

    /// Handles session messages from `inbound` until `shutdown` is
    /// cancelled, then closes every session.
    pub async fn run(
        self,
        mut inbound: mpsc::UnboundedReceiver<Message>,
        shutdown: CancellationToken,
    ) {
        let mut ended = self.inner.live.ended();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                Some(message) = inbound.recv() => self.handle(message),
                Some(end) = recv_ended(&mut ended) => self.ended(end),
            }
        }
        let mine: Vec<String> = self.inner.mine.lock().unwrap().drain().collect();
        for id in mine {
            self.inner.live.close(&id).await;
        }
        tracing::info!("WebRTC sessions stopped");
    }

    /// Handles one message from the Coordinator. Offers are set up in the
    /// background, so candidates and closes for other sessions are not held up.
    pub fn handle(&self, message: Message) {
        match message {
            Message::SessionOffer {
                session_id,
                sdp,
                ice_servers,
                site_token,
            } => {
                tokio::spawn(self.clone().start(session_id, sdp, ice_servers, site_token));
            }
            Message::SessionCandidate {
                session_id,
                candidate,
                ..
            } => {
                // An empty candidate only marks the end of the client's candidates.
                if !candidate.is_empty() {
                    self.inner.live.candidate(&session_id, candidate);
                }
            }
            Message::SessionClose { session_id, reason } => self.close(session_id, reason),
            _ => {}
        }
    }

    async fn start(
        self,
        session_id: String,
        sdp: String,
        ice_servers: Vec<IceServer>,
        site_token: String,
    ) {
        let claims = match self.inner.verifier.verify_token(&site_token).await {
            Ok(claims) => claims,
            Err(e) => {
                tracing::warn!(session_id, error = %e, "Refusing a session with an invalid site token");
                return self.send_error(
                    session_id,
                    session_error::INVALID_TOKEN,
                    "invalid site token",
                );
            }
        };
        if self.inner.mine.lock().unwrap().contains(&session_id) {
            return self
                .restart(session_id, sdp, ice_servers, claims.user_id)
                .await;
        }
        if self.inner.live.is_live(&session_id) {
            tracing::warn!(
                session_id,
                "Refusing an offer for a session opened on the API"
            );
            return self.send_error(
                session_id,
                session_error::INVALID_OFFER,
                "the session id is in use",
            );
        }
        self.inner.mine.lock().unwrap().insert(session_id.clone());
        self.inner.roles.insert(
            &session_id,
            vms_media::SessionOwner {
                user_id: claims.user_id,
                roles: claims.roles.clone(),
                sign_in: claims.sign_in,
                issued_at: claims.issued_at,
            },
        );
        let viewer = vms_media::Viewer {
            user_id: Some(claims.user_id),
            name: claims.username,
            role: claims.roles.into_iter().next(),
        };
        match self
            .inner
            .live
            .offer(
                &session_id,
                sdp,
                reeflow::ice_servers(&ice_servers),
                Some(viewer),
            )
            .await
        {
            vms_media::Offered::Answer(sdp) => {
                tracing::info!(session_id, "WebRTC session answered");
                let _ = self
                    .inner
                    .outbound
                    .send(Message::SessionAnswer { session_id, sdp });
            }
            vms_media::Offered::Refused(code, message) => {
                self.inner.mine.lock().unwrap().remove(&session_id);
                self.inner.roles.remove(&session_id);
                tracing::warn!(session_id, code, message, "Refusing a WebRTC session");
                self.send_error(session_id, &code, message);
            }
            vms_media::Offered::Gone(why) if why.is_empty() => {
                self.inner.mine.lock().unwrap().remove(&session_id);
                self.inner.roles.remove(&session_id);
            }
            vms_media::Offered::Gone(why) => {
                self.inner.mine.lock().unwrap().remove(&session_id);
                self.inner.roles.remove(&session_id);
                tracing::warn!(session_id, why, "WebRTC session setup failed");
                self.send_close(session_id, format!("setup failed: {why}"));
            }
        }
    }

    /// An ICE restart of a running session of the Coordinator's, allowed only
    /// with a site token of the user who opened it.
    async fn restart(
        self,
        session_id: String,
        sdp: String,
        ice_servers: Vec<IceServer>,
        user_id: uuid::Uuid,
    ) {
        let owner = self.inner.roles.owner(&session_id).map(|o| o.user_id);
        if owner != Some(user_id) {
            tracing::warn!(session_id, "Refusing an ICE restart by another user");
            return self.send_error(
                session_id,
                restart_error::FORBIDDEN,
                "only the user who opened the session may restart it",
            );
        }
        let restarted = self
            .inner
            .live
            .restart(&session_id, sdp, reeflow::ice_servers(&ice_servers))
            .await;
        match restarted {
            vms_media::Restarted::Answer(sdp) => {
                tracing::info!(session_id, "WebRTC session restarted ICE");
                let _ = self
                    .inner
                    .outbound
                    .send(Message::SessionAnswer { session_id, sdp });
            }
            vms_media::Restarted::NotFound => {
                self.send_error(session_id, restart_error::NOT_FOUND, "the session ended");
            }
            vms_media::Restarted::InProgress => self.send_error(
                session_id,
                restart_error::RESTART_IN_PROGRESS,
                "the session is being answered or restarted already",
            ),
            vms_media::Restarted::Refused(message) => {
                tracing::warn!(session_id, message, "Refusing an ICE restart");
                self.send_error(session_id, session_error::INVALID_OFFER, message);
            }
            vms_media::Restarted::Failed(why) => {
                tracing::warn!(session_id, why, "ICE restart failed");
                self.send_error(
                    session_id,
                    session_error::INVALID_OFFER,
                    format!("restart failed: {why}"),
                );
            }
        }
    }

    fn close(&self, session_id: String, reason: String) {
        if !self.inner.mine.lock().unwrap().remove(&session_id) {
            return;
        }
        self.inner.roles.remove(&session_id);
        let live = self.inner.live.clone();
        tokio::spawn(async move {
            if live.close(&session_id).await {
                tracing::info!(
                    session_id,
                    reason,
                    "WebRTC session closed by the Coordinator"
                );
            }
        });
    }

    /// A session the reeflow server ended, for `session_close` when it is
    /// the Coordinator's.
    fn ended(&self, (session_id, reason): (String, String)) {
        tracing::info!(session_id, reason, "WebRTC session ended");
        if self.inner.mine.lock().unwrap().remove(&session_id) {
            self.inner.roles.remove(&session_id);
            self.send_close(session_id, reason);
        }
    }

    fn send_error(&self, session_id: String, code: &str, message: impl Into<String>) {
        let _ = self.inner.outbound.send(Message::SessionError {
            session_id,
            code: code.to_owned(),
            message: message.into(),
        });
    }

    fn send_close(&self, session_id: String, reason: String) {
        let _ = self
            .inner
            .outbound
            .send(Message::SessionClose { session_id, reason });
    }
}

/// The next session the reeflow server ended; never ready without a receiver.
async fn recv_ended(
    ended: &mut Option<mpsc::UnboundedReceiver<(String, String)>>,
) -> Option<(String, String)> {
    match ended {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// Close reason of the sessions [`close_revoked_sessions`] ends.
pub const ACCESS_REVOKED: &str = "access revoked";

/// Closes the sessions of `user_id` opened with a token issued at or before
/// `revoked_at`, after the Coordinator revoked the user's access. Coordinator
/// sessions are reported to it with `session_close`. Returns how many closed.
pub async fn close_revoked_sessions(
    live: &vms_media::LiveSessions,
    roles: &vms_media::SessionRoles,
    user_id: uuid::Uuid,
    revoked_at: i64,
) -> usize {
    let mut closed = 0;
    for session_id in roles.sessions_revoked_by(user_id, revoked_at) {
        if live.revoke(&session_id, ACCESS_REVOKED).await {
            tracing::info!(session_id, user_id = %user_id, reason = ACCESS_REVOKED, "Closed a live session");
            closed += 1;
        }
    }
    closed
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use vms_core::{AuthClaims, VmsError};

    /// `iat` of the token "valid".
    const TOKEN_IAT: i64 = 1_000;

    /// Accepts the tokens "valid" and "other", of two users.
    struct FixedToken;

    #[async_trait::async_trait]
    impl AuthProvider for FixedToken {
        async fn verify_token(&self, token: &str) -> Result<AuthClaims, VmsError> {
            let user_id = match token {
                "valid" => uuid::Uuid::nil(),
                "other" => uuid::Uuid::from_u128(1),
                _ => return Err(VmsError::Unauthorized("bad token".into())),
            };
            Ok(AuthClaims {
                user_id,
                username: "test".into(),
                roles: vec!["viewer".into()],
                expires_at: i64::MAX,
                sign_in: None,
                issued_at: Some(TOKEN_IAT),
            })
        }

        fn provider_name(&self) -> &'static str {
            "fixed"
        }
    }

    fn offer(session_id: &str, sdp: &str, token: &str) -> Message {
        Message::SessionOffer {
            session_id: session_id.into(),
            sdp: sdp.into(),
            ice_servers: Vec::new(),
            site_token: token.into(),
        }
    }

    async fn error_code(outbound: &mut mpsc::UnboundedReceiver<Message>) -> String {
        match tokio::time::timeout(Duration::from_secs(2), outbound.recv()).await {
            Ok(Some(Message::SessionError {
                session_id, code, ..
            })) => {
                assert_eq!(session_id, "s1");
                code
            }
            other => panic!("expected a session_error, got {other:?}"),
        }
    }

    /// A manager on a reeflow WebRTC server that knows no cameras.
    async fn reeflow_manager(
        ice_timeout: Duration,
    ) -> (SessionManager, mpsc::UnboundedReceiver<Message>) {
        let engine =
            vms_media::LiveSessions::without_cameras("127.0.0.1:0".parse().unwrap(), ice_timeout)
                .await
                .unwrap();
        let (outbound, outbound_rx) = mpsc::unbounded_channel();
        let manager = SessionManager::new(
            Arc::new(FixedToken),
            outbound,
            Arc::new(engine),
            Arc::default(),
        );
        (manager, outbound_rx)
    }

    /// A browser's offer: one H.264 video transceiver to receive and the
    /// `ctl` DataChannel. No DTLS runs in these tests, so any fingerprint does.
    async fn client_offer() -> String {
        client_offer_with_ufrag("vmst")
    }

    fn client_offer_with_ufrag(ufrag: &str) -> String {
        let fingerprint = (0..32)
            .map(|i| format!("{i:02X}"))
            .collect::<Vec<_>>()
            .join(":");
        let media = |kind: &str, mid: u8| {
            format!(
                "c=IN IP4 0.0.0.0\r\na=ice-ufrag:{ufrag}\r\na=ice-pwd:0123456789abcdefghijklmn\r\n\
                 a=ice-options:trickle\r\na=fingerprint:sha-256 {fingerprint}\r\n\
                 a=setup:actpass\r\na=mid:{mid}\r\n{kind}"
            )
        };
        format!(
            "v=0\r\no=- 4611731400430051336 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n\
             a=group:BUNDLE 0 1\r\n\
             m=video 9 UDP/TLS/RTP/SAVPF 102\r\n{}\
             m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n{}",
            media(
                "a=recvonly\r\na=rtcp-mux\r\na=rtpmap:102 H264/90000\r\n\
                 a=rtcp-fb:102 nack pli\r\n\
                 a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n",
                0
            ),
            media("a=sctp-port:5000\r\na=max-message-size:262144\r\n", 1),
        )
    }

    async fn next(outbound: &mut mpsc::UnboundedReceiver<Message>) -> Message {
        tokio::time::timeout(Duration::from_secs(10), outbound.recv())
            .await
            .expect("no message within 10 s")
            .expect("outbound closed")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reeflow_session_is_answered_and_closed_by_the_coordinator() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;

        manager.handle(offer("s1", &client_offer().await, "valid"));
        match next(&mut outbound).await {
            Message::SessionAnswer { session_id, sdp } => {
                assert_eq!(session_id, "s1");
                assert!(sdp.contains("a=candidate"), "{sdp}");
            }
            other => panic!("expected session_answer, got {other:?}"),
        }
        assert_eq!(manager.session_count(), 1);

        manager.handle(Message::SessionClose {
            session_id: "s1".into(),
            reason: "client left".into(),
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while manager.session_count() > 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the session stayed open");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reeflow_session_that_never_connects_is_closed_toward_the_coordinator() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_millis(500)).await;
        let (inbound_tx, inbound) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(manager.clone().run(inbound, shutdown.clone()));

        inbound_tx
            .send(offer("s1", &client_offer().await, "valid"))
            .unwrap();
        assert!(matches!(
            next(&mut outbound).await,
            Message::SessionAnswer { .. }
        ));
        match next(&mut outbound).await {
            Message::SessionClose { session_id, .. } => assert_eq!(session_id, "s1"),
            other => panic!("expected session_close, got {other:?}"),
        }
        shutdown.cancel();
        run.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sessions_opened_on_the_api_are_neither_reported_nor_closed_by_the_coordinator() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(1)).await;
        let live = manager.inner.live.clone();
        let (_inbound_tx, inbound) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(manager.clone().run(inbound, shutdown.clone()));

        let answered = live
            .offer("api-1", client_offer().await, Vec::new(), None)
            .await;
        assert!(matches!(answered, vms_media::Offered::Answer(_)));
        manager.handle(Message::SessionClose {
            session_id: "api-1".into(),
            reason: "not the Coordinator's".into(),
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(live.answered(), ["api-1"]);
        // The session ends without ICE; nothing goes to the Coordinator.
        let sent = tokio::time::timeout(Duration::from_secs(3), outbound.recv()).await;
        assert!(sent.is_err(), "sent {sent:?}");
        assert!(live.answered().is_empty());
        shutdown.cancel();
        run.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_revoked_coordinator_session_is_closed_toward_the_coordinator() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;
        let (live, roles) = (manager.inner.live.clone(), manager.inner.roles.clone());
        let (_inbound_tx, inbound) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(manager.clone().run(inbound, shutdown.clone()));

        manager.handle(offer("s1", &client_offer().await, "valid"));
        assert!(matches!(
            next(&mut outbound).await,
            Message::SessionAnswer { .. }
        ));
        assert_eq!(roles.sessions_of(uuid::Uuid::nil()), ["s1"]);
        assert_eq!(roles.owner("s1").unwrap().roles, ["viewer"]);

        assert!(live.revoke("s1", "account deleted").await);
        match next(&mut outbound).await {
            Message::SessionClose { session_id, reason } => {
                assert_eq!(
                    (session_id.as_str(), reason.as_str()),
                    ("s1", "account deleted")
                );
            }
            other => panic!("expected session_close, got {other:?}"),
        }
        assert_eq!(roles.owner("s1"), None);
        assert!(!live.revoke("s1", "again").await);
        shutdown.cancel();
        run.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn access_revoked_closes_sessions_from_tokens_issued_until_then() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;
        let (live, roles) = (manager.inner.live.clone(), manager.inner.roles.clone());
        let (_inbound_tx, inbound) = mpsc::unbounded_channel();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(manager.clone().run(inbound, shutdown.clone()));

        manager.handle(offer("s1", &client_offer().await, "valid"));
        assert!(matches!(
            next(&mut outbound).await,
            Message::SessionAnswer { .. }
        ));
        let user = uuid::Uuid::nil();

        // A revocation older than the token leaves the session alone.
        assert_eq!(
            close_revoked_sessions(&live, &roles, user, TOKEN_IAT - 1).await,
            0
        );
        assert_eq!(
            close_revoked_sessions(&live, &roles, uuid::Uuid::new_v4(), TOKEN_IAT).await,
            0
        );
        assert_eq!(live.answered(), ["s1"]);

        assert_eq!(
            close_revoked_sessions(&live, &roles, user, TOKEN_IAT).await,
            1
        );
        match next(&mut outbound).await {
            Message::SessionClose { session_id, reason } => {
                assert_eq!(
                    (session_id.as_str(), reason.as_str()),
                    ("s1", ACCESS_REVOKED)
                );
            }
            other => panic!("expected session_close, got {other:?}"),
        }
        assert_eq!(roles.owner("s1"), None);
        shutdown.cancel();
        run.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reeflow_offer_with_an_invalid_site_token_is_refused() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;

        manager.handle(offer("s1", &client_offer().await, "forged"));

        assert_eq!(
            error_code(&mut outbound).await,
            session_error::INVALID_TOKEN
        );
        assert_eq!(manager.session_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unusable_offer_is_refused_by_reeflow() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;

        manager.handle(offer("s1", "this is not SDP", "valid"));

        assert_eq!(
            error_code(&mut outbound).await,
            session_error::INVALID_OFFER
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_second_offer_for_a_coordinator_session_restarts_ice_for_its_owner_only() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;
        let (live, roles) = (manager.inner.live.clone(), manager.inner.roles.clone());

        manager.handle(offer("s1", &client_offer().await, "valid"));
        assert!(matches!(
            next(&mut outbound).await,
            Message::SessionAnswer { .. }
        ));

        manager.handle(offer("s1", &client_offer_with_ufrag("next"), "other"));
        assert_eq!(error_code(&mut outbound).await, restart_error::FORBIDDEN);
        manager.handle(offer("s1", &client_offer().await, "valid"));
        assert_eq!(
            error_code(&mut outbound).await,
            session_error::INVALID_OFFER,
            "same credentials"
        );
        manager.handle(offer("s1", &client_offer_with_ufrag("next"), "bad"));
        assert_eq!(
            error_code(&mut outbound).await,
            session_error::INVALID_TOKEN
        );

        manager.handle(offer("s1", &client_offer_with_ufrag("next"), "valid"));
        match next(&mut outbound).await {
            Message::SessionAnswer { session_id, sdp } => {
                assert_eq!(session_id, "s1");
                assert!(sdp.contains("a=candidate"), "{sdp}");
            }
            other => panic!("expected session_answer, got {other:?}"),
        }
        // Refused restarts left the session and its owner alone.
        assert_eq!(live.answered(), ["s1"]);
        assert_eq!(roles.sessions_of(uuid::Uuid::nil()), ["s1"]);
        assert!(manager.inner.mine.lock().unwrap().contains("s1"));
        assert_eq!(manager.session_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_coordinator_cannot_offer_for_a_session_opened_on_the_api() {
        let (manager, mut outbound) = reeflow_manager(Duration::from_secs(30)).await;
        let live = manager.inner.live.clone();
        let answered = live
            .offer("s1", client_offer().await, Vec::new(), None)
            .await;
        assert!(matches!(answered, vms_media::Offered::Answer(_)));
        manager.handle(offer("s1", &client_offer_with_ufrag("next"), "valid"));
        assert_eq!(
            error_code(&mut outbound).await,
            session_error::INVALID_OFFER
        );
        assert!(!manager.inner.mine.lock().unwrap().contains("s1"));
        assert!(live.is_live("s1"));
    }
}
