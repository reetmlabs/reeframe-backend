//! Local authentication: first-run admin setup and username/password login.
//!
//! `POST /auth/setup` is the only unauthenticated write endpoint in the API,
//! because there is no admin to authenticate as yet. It needs the one-time
//! setup token the daemon shows on the console, and refuses to run once any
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
    /// The one-time token the daemon prints on its first start and keeps in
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
                "setup_token is required; the daemon prints it on first start and keeps it in the setup-token file in its data directory",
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
    if body.password.len() < MIN_PASSWORD_LEN {
        return Err(ApiError::bad_request(format!(
            "password must be at least {MIN_PASSWORD_LEN} characters"
        )));
    }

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

    let found = state.user_repo.get_by_username(&body.username).await?;
    let user = match found {
        Some(u) if u.enabled && verify_password(&body.password, &u.password_hash) => u,
        other => {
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
/// Tokens are stateless, so this only records the sign-out in the activity
/// log (the audit middleware does) and the app discards its tokens.
#[endpoint]
pub async fn logout() -> NoContent {
    NoContent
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

    let claims = state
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

    let access_token = state.auth_provider.issue_access_token(&user)?;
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
    let access_token = state.auth_provider.issue_access_token(&user)?;
    let refresh_token = state.auth_provider.issue_refresh_token(&user)?;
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
        let setup_access = auth_provider.issue_access_token(&admin).unwrap();
        let setup_refresh = auth_provider.issue_refresh_token(&admin).unwrap();
        auth_provider.verify_token(&setup_access).await.unwrap();

        // -- POST /auth/login --
        let logged_in = user_repo
            .get_by_username("admin")
            .await
            .unwrap()
            .filter(|u| u.enabled)
            .filter(|u| verify_password("correct horse battery staple", &u.password_hash))
            .unwrap();
        let login_access = auth_provider.issue_access_token(&logged_in).unwrap();
        auth_provider.verify_token(&login_access).await.unwrap();

        // -- POST /auth/refresh --
        let refresh_claims = auth_provider.verify_refresh_token(&setup_refresh).unwrap();
        let refreshed_user = user_repo
            .get(refresh_claims.user_id)
            .await
            .unwrap()
            .unwrap();
        let new_access = auth_provider.issue_access_token(&refreshed_user).unwrap();
        auth_provider.verify_token(&new_access).await.unwrap();
    }
}
