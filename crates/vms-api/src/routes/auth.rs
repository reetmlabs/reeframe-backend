//! Local authentication: first-run admin setup and username/password login.
//!
//! `POST /auth/setup` is the only unauthenticated write endpoint in the API,
//! because there is no admin to authenticate as yet. It needs the one-time
//! setup token the daemon keeps in a file only root and its own user can read, and refuses to run once any
//! user exists.

use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::{AuditOutcome, AuthClaims};
use vms_db::{
    entities::user::{self, UserRole},
    repos::user::{verify_password, CreateUser},
};

use crate::{
    error::{parse_body, ApiError},
    reply::{Created, NoContent},
    state::AppState,
};

/// The most of an attempted user name the activity log keeps.
const MAX_LOGGED_NAME: usize = 64;

/// Passwords shorter than this are rejected at setup/creation time. This is a
/// floor against trivially weak values, not a full password policy.
pub(crate) const MIN_PASSWORD_LEN: usize = 8;

/// bcrypt ignores everything past 72 bytes, so longer passwords are refused
/// instead of silently shortened.
pub(crate) const MAX_PASSWORD_BYTES: usize = 72;

/// Refuses a password under [`MIN_PASSWORD_LEN`] characters or over
/// [`MAX_PASSWORD_BYTES`] bytes.
pub(crate) fn check_password(password: &str) -> Result<(), ApiError> {
    if password.chars().count() < MIN_PASSWORD_LEN {
        return Err(ApiError::bad_request(format!(
            "password must be at least {MIN_PASSWORD_LEN} characters"
        )));
    }
    if password.len() > MAX_PASSWORD_BYTES {
        return Err(ApiError::bad_request(format!(
            "password must be at most {MAX_PASSWORD_BYTES} bytes"
        )));
    }
    Ok(())
}

/// Generic message for every login failure (unknown username, wrong password,
/// disabled account), so a caller can't enumerate usernames or account state.
const INVALID_CREDENTIALS: &str = "invalid username or password";

// -- DTOs --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct UserDto {
    pub id: Uuid,
    pub username: String,
    pub role: UserRole,
    pub enabled: bool,
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
    pub updated_at: chrono::DateTime<chrono::FixedOffset>,
}

impl From<user::Model> for UserDto {
    fn from(m: user::Model) -> Self {
        Self {
            id: m.id,
            username: m.username,
            role: m.role,
            enabled: m.enabled,
            created_at: m.created_at,
            updated_at: m.updated_at,
        }
    }
}

/// `GET /auth/me`: the user and what their role may do.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct MeDto {
    #[serde(flatten)]
    pub user: UserDto,
    /// Dotted permission names, such as `"cameras.write"`.
    pub permissions: Vec<&'static str>,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AuthResponse {
    pub access_token: String,
    pub refresh_token: String,
    pub user: UserDto,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct SetupBody {
    pub username: String,
    pub password: String,
    /// The one-time token the daemon writes on its first start to
    /// `setup-token` in its data directory.
    #[serde(default)]
    pub setup_token: Option<String>,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct LoginBody {
    pub username: String,
    pub password: String,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct RefreshBody {
    pub refresh_token: String,
}

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct AccessTokenResponse {
    pub access_token: String,
}

// -- Handlers --

/// POST /auth/setup
///
/// Creates the first admin user. Returns `409` once any user exists, whatever
/// the token; otherwise `401` without a setup token and `403` with a wrong one.
#[endpoint(request_body = SetupBody)]
pub async fn setup(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<AuthResponse>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: SetupBody = parse_body(req).await?;

    let setup_token = state.setup_token.lock().await;
    let already_done = || async {
        record_auth(
            state,
            req,
            "auth.setup",
            &body.username,
            None,
            AuditOutcome::Denied,
            "setup has already been completed",
        )
        .await;
        ApiError::conflict("setup has already been completed")
    };
    if state.user_repo.count().await? > 0 {
        return Err(already_done().await);
    }
    let token_error = match body.setup_token.as_deref().filter(|t| !t.is_empty()) {
        None => Some((
            "missing setup token",
            ApiError::unauthorized(
                "setup_token is required; the daemon writes it on first start to the setup-token file in its data directory",
            ),
        )),
        Some(token) if !setup_token.matches(token) => Some((
            "wrong setup token",
            ApiError::forbidden("setup_token is wrong"),
        )),
        Some(_) => None,
    };
    if let Some((reason, error)) = token_error {
        record_auth(
            state,
            req,
            "auth.setup",
            &body.username,
            None,
            AuditOutcome::Denied,
            reason,
        )
        .await;
        return Err(error);
    }
    check_password(&body.password)?;

    let Some(user) = state
        .user_repo
        .create_first(CreateUser {
            username: body.username.clone(),
            password: body.password,
            role: UserRole::Admin,
        })
        .await?
    else {
        return Err(already_done().await);
    };
    setup_token.consume();

    record_auth(
        state,
        req,
        "auth.setup",
        &user.username,
        Some(&user),
        AuditOutcome::Success,
        "",
    )
    .await;
    issue_tokens(state, user).map(|Json(reply)| Created(reply))
}

/// POST /auth/login
#[endpoint(request_body = LoginBody)]
pub async fn login(req: &mut Request, depot: &mut Depot) -> Result<Json<AuthResponse>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: LoginBody = parse_body(req).await?;

    let addr = crate::audit::client_addr(req);
    if let Some(wait) = state.login_throttle.locked(&body.username, addr.as_deref()) {
        record_auth(
            state,
            req,
            "auth.sign_in",
            &body.username,
            None,
            AuditOutcome::Denied,
            "locked after too many failed sign-ins",
        )
        .await;
        let minutes = wait.as_secs().div_ceil(60);
        return Err(ApiError::too_many_requests(
            format!("too many failed sign-ins; try again in {minutes} minutes"),
            wait.as_secs().max(1),
        ));
    }

    let found = state.user_repo.get_by_username(&body.username).await?;
    // An unknown user still costs a bcrypt check, so timing doesn't reveal it.
    let password_ok = verify_password(
        &body.password,
        found
            .as_ref()
            .map_or(vms_db::repos::user::dummy_password_hash(), |u| {
                u.password_hash.as_str()
            }),
    );
    let user = match found {
        Some(u) if u.enabled && password_ok => u,
        other => {
            state.login_throttle.failed(&body.username, addr.as_deref());
            // The log says why; the caller only learns that sign-in failed.
            let reason = match &other {
                None => "unknown user",
                Some(u) if !u.enabled => "account disabled",
                Some(_) => "wrong password",
            };
            record_auth(
                state,
                req,
                "auth.sign_in",
                &body.username,
                other.as_ref(),
                AuditOutcome::Denied,
                reason,
            )
            .await;
            return Err(ApiError::unauthorized(INVALID_CREDENTIALS));
        }
    };
    state.login_throttle.succeeded(&body.username);

    record_auth(
        state,
        req,
        "auth.sign_in",
        &user.username,
        Some(&user),
        AuditOutcome::Success,
        "",
    )
    .await;
    issue_tokens(state, user)
}

/// POST /auth/logout
///
/// Signs out this device: the refresh token of the sign-in the access token
/// belongs to stops working and that sign-in's live sessions close. Other
/// devices stay signed in. A token from before 0.4.1, which names no
/// sign-in, signs out everywhere instead. Access tokens run out on their own
/// within minutes. The audit middleware records the sign-out.
#[endpoint]
pub async fn logout(depot: &mut Depot) -> Result<NoContent, ApiError> {
    if let (Ok(state), Ok(claims)) = (depot.obtain::<AppState>(), depot.obtain::<AuthClaims>()) {
        match claims.sign_in {
            Some(sign_in) => {
                let expires = chrono::Utc::now()
                    + chrono::Duration::seconds(state.auth_provider.refresh_ttl_secs());
                state
                    .user_repo
                    .revoke_sign_in(sign_in, claims.user_id, expires.fixed_offset())
                    .await?;
                crate::routes::live::close_sign_in_sessions(state, sign_in, "signed out").await;
            }
            None => sign_out_everywhere(state, claims.user_id, "signed out").await?,
        }
    }
    Ok(NoContent)
}

/// POST /auth/logout/all
///
/// Signs out everywhere: every refresh token of the caller issued until now
/// stops working and all their live sessions close, on every device. Access
/// tokens run out on their own within minutes. The audit middleware records
/// the sign-out.
#[endpoint]
pub async fn logout_all(depot: &mut Depot) -> Result<NoContent, ApiError> {
    if let (Ok(state), Ok(claims)) = (depot.obtain::<AppState>(), depot.obtain::<AuthClaims>()) {
        sign_out_everywhere(state, claims.user_id, "signed out everywhere").await?;
    }
    Ok(NoContent)
}

async fn sign_out_everywhere(
    state: &AppState,
    user_id: Uuid,
    reason: &str,
) -> Result<(), ApiError> {
    state.user_repo.revoke_tokens(user_id).await?;
    crate::routes::live::close_user_sessions(state, user_id, reason).await;
    Ok(())
}

/// Records a sign-in or setup attempt for `username`, which `user` is when it
/// exists. Passwords are never logged.
async fn record_auth(
    state: &AppState,
    req: &Request,
    action: &str,
    username: &str,
    user: Option<&user::Model>,
    outcome: AuditOutcome,
    reason: &str,
) {
    let Some(action) = vms_core::audit::find_action(action) else {
        return;
    };
    let mut entry = crate::audit::entry(
        action,
        None,
        req,
        user.map(|u| u.id.to_string()),
        outcome,
        serde_json::json!({}),
    );
    entry.actor_id = user.map(|u| u.id);
    entry.actor_name = Some(username.trim().chars().take(MAX_LOGGED_NAME).collect());
    entry.actor_role = user.map(|u| u.role.as_str().to_owned());
    if !reason.is_empty() {
        entry.metadata["reason"] = reason.into();
    }
    crate::audit::write(state.audit_sink.as_ref(), entry).await;
}

/// POST /auth/refresh
///
/// Exchanges a refresh token for a new access token. The refresh token itself
/// is not rotated.
#[endpoint(request_body = RefreshBody)]
pub async fn refresh(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<AccessTokenResponse>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: RefreshBody = parse_body(req).await?;

    let (claims, issued_ms) = state
        .auth_provider
        .verify_refresh_token(&body.refresh_token)?;

    // Re-fetch the user instead of trusting the claims' role/enabled state,
    // since both can change in the (potentially 30-day) window since the
    // refresh token was issued.
    let user = state
        .user_repo
        .get(claims.user_id)
        .await?
        .filter(|u| u.enabled)
        .ok_or_else(|| ApiError::unauthorized("account no longer exists or is disabled"))?;
    if user
        .tokens_revoked_at
        .is_some_and(|revoked| issued_ms < revoked.timestamp_millis())
    {
        return Err(ApiError::unauthorized(
            "this session has ended; sign in again",
        ));
    }
    if let Some(sign_in) = claims.sign_in {
        if state.user_repo.is_sign_in_revoked(sign_in).await? {
            return Err(ApiError::unauthorized(
                "this session has ended; sign in again",
            ));
        }
    }

    let access_token = state
        .auth_provider
        .issue_access_token(&user, claims.sign_in)?;
    Ok(Json(AccessTokenResponse { access_token }))
}

/// GET /auth/me
///
/// The caller's own identity, from the validated access token, with the
/// permissions of their role. Requires the auth middleware to have run, since
/// it injects the [`AuthClaims`] read here.
#[endpoint]
pub async fn me(depot: &mut Depot) -> Result<Json<MeDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let claims = depot
        .obtain::<AuthClaims>()
        .expect("AuthClaims not in depot, auth middleware did not run");

    let user = state
        .user_repo
        .get(claims.user_id)
        .await?
        .ok_or_else(|| ApiError::unauthorized("account no longer exists"))?;

    let permissions = user
        .role
        .role()
        .permissions()
        .iter()
        .map(|p| p.as_str())
        .collect();
    Ok(Json(MeDto {
        user: UserDto::from(user),
        permissions,
    }))
}

fn issue_tokens(state: &AppState, user: user::Model) -> Result<Json<AuthResponse>, ApiError> {
    let sign_in = Some(Uuid::new_v4());
    let access_token = state.auth_provider.issue_access_token(&user, sign_in)?;
    let refresh_token = state.auth_provider.issue_refresh_token(&user, sign_in)?;
    Ok(Json(AuthResponse {
        access_token,
        refresh_token,
        user: UserDto::from(user),
    }))
}

// -- Tests --

#[cfg(test)]
mod tests {
    use sea_orm_migration::MigratorTrait;
    use vms_core::AuthProvider;
    use vms_db::{Migrator, UserRepo};

    use super::*;
    use crate::auth::LocalJwtAuthProvider;

    async fn test_user_repo() -> UserRepo {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        UserRepo::new(db)
    }

    /// The setup, login and refresh flow works end to end with only `UserRepo`
    /// and `LocalJwtAuthProvider`, with no `CoordinatorJwksAuthProvider` or
    /// `jwks_url`. `main.rs` always builds `AppState::auth_provider` regardless
    /// of `[auth] mode`, and these handlers only read `state.auth_provider`, so
    /// this is the same code path production runs without a Coordinator.
    #[tokio::test]
    async fn setup_then_login_then_refresh_never_touches_coordinator() {
        let user_repo = test_user_repo().await;
        let auth_provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);

        // -- POST /auth/setup --
        assert_eq!(user_repo.count().await.unwrap(), 0);
        let admin = user_repo
            .create(CreateUser {
                username: "admin".into(),
                password: "correct horse battery staple".into(),
                role: UserRole::Admin,
            })
            .await
            .unwrap();
        let setup_access = auth_provider.issue_access_token(&admin, None).unwrap();
        let setup_refresh = auth_provider.issue_refresh_token(&admin, None).unwrap();
        auth_provider.verify_token(&setup_access).await.unwrap();

        // -- POST /auth/login --
        let logged_in = user_repo
            .get_by_username("admin")
            .await
            .unwrap()
            .filter(|u| u.enabled)
            .filter(|u| verify_password("correct horse battery staple", &u.password_hash))
            .unwrap();
        let login_access = auth_provider.issue_access_token(&logged_in, None).unwrap();
        auth_provider.verify_token(&login_access).await.unwrap();

        // -- POST /auth/refresh --
        let (refresh_claims, _) = auth_provider.verify_refresh_token(&setup_refresh).unwrap();
        let refreshed_user = user_repo
            .get(refresh_claims.user_id)
            .await
            .unwrap()
            .unwrap();
        let new_access = auth_provider
            .issue_access_token(&refreshed_user, None)
            .unwrap();
        auth_provider.verify_token(&new_access).await.unwrap();
    }

    /// The check `POST /auth/refresh` makes: a refresh token issued before
    /// the user's sessions were ended is refused, one issued after works.
    #[tokio::test]
    async fn a_refresh_token_from_before_a_sign_out_is_refused() {
        let user_repo = test_user_repo().await;
        let auth_provider = LocalJwtAuthProvider::new("test-secret", 900, 2_592_000);
        let user = user_repo
            .create(CreateUser {
                username: "admin".into(),
                password: "correct horse battery staple".into(),
                role: UserRole::Admin,
            })
            .await
            .unwrap();
        let old = auth_provider.issue_refresh_token(&user, None).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        user_repo.revoke_tokens(user.id).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let new = auth_provider.issue_refresh_token(&user, None).unwrap();

        let revoked = user_repo
            .get(user.id)
            .await
            .unwrap()
            .unwrap()
            .tokens_revoked_at
            .unwrap()
            .timestamp_millis();
        let (_, old_ms) = auth_provider.verify_refresh_token(&old).unwrap();
        let (_, new_ms) = auth_provider.verify_refresh_token(&new).unwrap();
        assert!(old_ms < revoked);
        assert!(new_ms >= revoked);
    }

    #[test]
    fn passwords_must_be_8_characters_to_72_bytes() {
        assert!(check_password("short").is_err());
        assert!(check_password("eight ch").is_ok());
        assert!(check_password(&"x".repeat(72)).is_ok());
        assert!(check_password(&"x".repeat(73)).is_err());
        assert!(check_password(&"ä".repeat(37)).is_err());
    }
}
