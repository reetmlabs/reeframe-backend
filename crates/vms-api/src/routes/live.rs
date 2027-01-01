//! WebRTC live sessions signed in on the API, on the same reeflow WebRTC
//! server as the Coordinator's sessions. Signaling has WHEP's HTTP shape;
//! the client picks cameras over the session's `ctl` DataChannel.

use salvo::prelude::*;
use vms_core::rbac::Role;
use vms_core::AuthClaims;

use crate::error::ApiError;
use crate::reply::{NoContent, SdpAnswer, SdpCreated};
use crate::state::AppState;

/// Largest SDP offer taken.
const MAX_OFFER: usize = 64 * 1024;

/// POST /live/sessions, with an SDP offer as `application/sdp`
///
/// Opens a WebRTC live session (WHEP-style signaling)
///
/// Answers with the server's SDP, ICE candidates included. The session plays
/// nothing until the client asks for cameras on its `ctl` DataChannel, as
/// below. Errors carry a `code`: `invalid_offer` (400, 413, 415) or
/// `too_many_sessions` (503).
#[endpoint(
    request_body(
        content = String,
        content_type = "application/sdp",
        description = "The client's SDP offer: video transceivers to receive, an audio transceiver for talk-back if wanted, and the `ctl` DataChannel."
    ),
    responses(
        (status_code = 413, description = "The offer is over 64 KiB (`invalid_offer`)"),
        (status_code = 415, description = "The body isn't `application/sdp` (`invalid_offer`)"),
        (status_code = 503, description = "The server runs `webrtc.max_sessions` sessions already (`too_many_sessions`)"),
    )
)]
pub async fn create_session(req: &mut Request, depot: &mut Depot) -> Result<SdpCreated, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let claims = depot
        .obtain::<AuthClaims>()
        .expect("AuthClaims not in depot, auth middleware did not run")
        .clone();
    let sdp = read_offer(req).await?;

    let roles = current_roles(state, &claims).await?;
    let session_id = uuid::Uuid::new_v4().to_string();
    // Known before the offer, so the session's first requests are checked.
    state.session_roles.insert(
        &session_id,
        vms_media::SessionOwner {
            user_id: claims.user_id,
            roles: roles.clone(),
            sign_in: claims.sign_in,
            issued_at: claims.issued_at,
        },
    );
    let viewer = vms_media::Viewer {
        user_id: Some(claims.user_id),
        name: claims.username.clone(),
        role: roles.first().cloned(),
    };
    let offered = state
        .live_sessions
        .offer(&session_id, sdp, Vec::new(), Some(viewer))
        .await;
    match offered {
        vms_media::Offered::Answer(sdp) => {
            tracing::info!(session_id, user = %claims.username, "WebRTC session opened on the API");
            Ok(SdpCreated {
                sdp,
                location: format!("/live/sessions/{session_id}"),
            })
        }
        vms_media::Offered::Refused(code, message) => {
            state.session_roles.remove(&session_id);
            tracing::warn!(session_id, code, message, "Refused a WebRTC session");
            Err(refused(&code, message))
        }
        vms_media::Offered::Gone(why) => {
            state.session_roles.remove(&session_id);
            tracing::warn!(session_id, why, "WebRTC session setup failed");
            Err(ApiError::internal("the session could not be set up"))
        }
    }
}

/// The SDP offer in the body: `application/sdp`, UTF-8, at most 64 KiB.
async fn read_offer(req: &mut Request) -> Result<String, ApiError> {
    let content_type = req
        .content_type()
        .map(|m| m.essence_str().to_ascii_lowercase());
    if content_type.as_deref() != Some("application/sdp") {
        return Err(ApiError::with_code(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid_offer",
            "send the offer as application/sdp",
        ));
    }
    let body = req.payload_with_max_size(MAX_OFFER).await.map_err(|_| {
        ApiError::with_code(
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_offer",
            "the offer is over 64 KiB",
        )
    })?;
    String::from_utf8(body.to_vec()).map_err(|_| {
        ApiError::with_code(
            StatusCode::BAD_REQUEST,
            "invalid_offer",
            "the offer is not UTF-8",
        )
    })
}

/// PATCH /live/sessions/{id}, with an ICE-restart offer as `application/sdp`
///
/// Restarts ICE on a running session
///
/// For a client whose network changed, or whose path broke: send a new offer
/// for the same peer connection with new ICE credentials (`restartIce()`,
/// then `createOffer()`), with the same m-lines and mids, after ICE gathering
/// finished. The answer carries the server's candidates again. The session
/// id, the `ctl` DataChannel and what each mid plays stay; video goes on once
/// ICE connects on the new path. Only the user who opened the session may
/// restart it. A refused restart leaves the session as it was. Errors carry a
/// `code`: `invalid_offer` (400, 413, 415), `not_found` (404), `forbidden`
/// (403) or `restart_in_progress` (409).
#[endpoint(
    parameters(("id" = String, Path, description = "The session id from `Location`.")),
    request_body(
        content = String,
        content_type = "application/sdp",
        description = "The client's ICE-restart offer: new `ice-ufrag` and `ice-pwd`, the same m-lines and mids as the session's offer."
    ),
    responses(
        (status_code = 400, description = "Not an ICE restart of this session's offer: the m-lines or mids changed, or the ICE credentials didn't (`invalid_offer`)"),
        (status_code = 403, description = "Another user opened the session (`forbidden`)"),
        (status_code = 404, description = "No such session, or it has ended (`not_found`)"),
        (status_code = 409, description = "The session is being answered or restarted already (`restart_in_progress`)"),
        (status_code = 413, description = "The offer is over 64 KiB (`invalid_offer`)"),
        (status_code = 415, description = "The body isn't `application/sdp` (`invalid_offer`)"),
    )
)]
pub async fn restart_session(req: &mut Request, depot: &mut Depot) -> Result<SdpAnswer, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let claims = depot
        .obtain::<AuthClaims>()
        .expect("AuthClaims not in depot, auth middleware did not run")
        .clone();
    let id = req.param::<String>("id").unwrap_or_default();
    let not_found = || {
        ApiError::with_code(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("session {id} not found"),
        )
    };
    let owner = state.session_roles.owner(&id).ok_or_else(not_found)?;
    if !state.live_sessions.is_live(&id) {
        return Err(not_found());
    }
    if owner.user_id != claims.user_id {
        return Err(ApiError::with_code(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only the user who opened the session may restart it",
        ));
    }
    current_roles(state, &claims).await?;
    let sdp = read_offer(req).await?;
    match state.live_sessions.restart(&id, sdp, Vec::new()).await {
        vms_media::Restarted::Answer(sdp) => {
            tracing::info!(session_id = id, user = %claims.username, "WebRTC session restarted ICE on the API");
            Ok(SdpAnswer(sdp))
        }
        vms_media::Restarted::NotFound => Err(not_found()),
        vms_media::Restarted::InProgress => Err(ApiError::with_code(
            StatusCode::CONFLICT,
            "restart_in_progress",
            "the session is being answered or restarted already",
        )),
        vms_media::Restarted::Refused(message) => {
            tracing::warn!(session_id = id, message, "Refused an ICE restart");
            Err(ApiError::with_code(
                StatusCode::BAD_REQUEST,
                "invalid_offer",
                message,
            ))
        }
        vms_media::Restarted::Failed(why) => {
            tracing::warn!(session_id = id, why, "ICE restart failed");
            Err(ApiError::internal("the restart could not be answered"))
        }
    }
}

/// The roles a new session runs with: a local user's current role, since an
/// access token outlives a role change, disable or revocation. Users from
/// the Coordinator keep their token's roles.
async fn current_roles(state: &AppState, claims: &AuthClaims) -> Result<Vec<String>, ApiError> {
    let Some(user) = state.user_repo.get(claims.user_id).await? else {
        return Ok(claims.roles.clone());
    };
    if !user.enabled {
        return Err(ApiError::unauthorized("account is disabled"));
    }
    // API keys never expire; deleting the key revokes them.
    if claims.expires_at != i64::MAX {
        let issued = claims.expires_at - state.auth_provider.access_ttl_secs();
        if user
            .tokens_revoked_at
            .is_some_and(|revoked| issued < revoked.timestamp())
        {
            return Err(ApiError::unauthorized(
                "this session has ended; sign in again",
            ));
        }
    }
    if let Some(sign_in) = claims.sign_in {
        if state.user_repo.is_sign_in_revoked(sign_in).await? {
            return Err(ApiError::unauthorized(
                "this session has ended; sign in again",
            ));
        }
    }
    Ok(vec![user.role.as_str().to_owned()])
}

/// Closes every live session of `user_id`, from the API or the Coordinator,
/// after their account was disabled, deleted, given another role or had its
/// tokens revoked.
pub(crate) async fn close_user_sessions(state: &AppState, user_id: uuid::Uuid, reason: &str) {
    for session_id in state.session_roles.sessions_of(user_id) {
        if state.live_sessions.revoke(&session_id, reason).await {
            tracing::info!(session_id, user_id = %user_id, reason, "Closed a live session");
        }
    }
}

/// Closes the live sessions opened with tokens of `sign_in`, after that
/// device signed out.
pub(crate) async fn close_sign_in_sessions(state: &AppState, sign_in: uuid::Uuid, reason: &str) {
    for session_id in state.session_roles.sessions_of_sign_in(sign_in) {
        if state.live_sessions.revoke(&session_id, reason).await {
            tracing::info!(session_id, sign_in = %sign_in, reason, "Closed a live session");
        }
    }
}

/// The error for an offer the WebRTC server refused with `code`.
fn refused(code: &str, message: String) -> ApiError {
    match code {
        "too_many_sessions" => ApiError::with_code(
            StatusCode::SERVICE_UNAVAILABLE,
            "too_many_sessions",
            message,
        ),
        _ => ApiError::with_code(StatusCode::BAD_REQUEST, "invalid_offer", message),
    }
}

/// DELETE /live/sessions/{id}
///
/// Ends a session opened with `POST /live/sessions`. Only its owner or an
/// Admin may; anyone else, and a session that has ended, gets 404.
#[endpoint(parameters(("id" = String, Path, description = "The session id from `Location`.")))]
pub async fn delete_session(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let claims = depot
        .obtain::<AuthClaims>()
        .expect("AuthClaims not in depot, auth middleware did not run");
    let id = req.param::<String>("id").unwrap_or_default();
    let not_found = || ApiError::not_found(format!("session {id} not found"));
    let owner = state.session_roles.owner(&id).ok_or_else(not_found)?;
    let admin = claims
        .roles
        .iter()
        .any(|r| Role::parse(r) == Some(Role::Admin));
    if owner.user_id != claims.user_id && !admin {
        return Err(not_found());
    }
    state.live_sessions.close(&id).await;
    tracing::info!(session_id = id, user = %claims.username, "WebRTC session closed on the API");
    Ok(NoContent)
}
