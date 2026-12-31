//! Local users (`/users`) and their API keys (`/users/{id}/api-keys`).
//!
//! Users with `users.manage` (Admin) create, edit and delete users;
//! `users.read` (Admin, Auditor) lists them. Anyone may read their own
//! account and change their own password, giving the current one. API keys
//! are self-service: a caller may only create, list or revoke their own keys
//! (`AuthClaims.user_id` must equal the `{id}` path segment). No admin can
//! manage another user's keys.

use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::rbac::{Permission, Role};
use vms_core::AuthClaims;
use vms_db::{
    entities::api_key,
    repos::api_key::CreateApiKey,
    repos::user::{verify_password, CreateUser, UpdateUser},
};

use super::auth::{check_password, UserDto};
use crate::{
    access::caller_can,
    error::{parse_body, parse_id, ApiError},
    reply::{Created, NoContent},
    state::AppState,
};

// -- DTOs --

#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct ApiKeyDto {
    pub id: Uuid,
    pub name: String,
    pub last_used: Option<chrono::DateTime<chrono::FixedOffset>>,
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
}

impl From<api_key::Model> for ApiKeyDto {
    fn from(m: api_key::Model) -> Self {
        Self {
            id: m.id,
            name: m.name,
            last_used: m.last_used,
            created_at: m.created_at,
        }
    }
}

/// Returned only from `create_api_key`, the one time the raw key is available.
/// Kept separate from `ApiKeyDto` so no other endpoint can return the raw key.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct CreatedApiKeyDto {
    pub id: Uuid,
    pub name: String,
    pub key: String,
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct CreateApiKeyBody {
    pub name: String,
}

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct CreateUserBody {
    pub username: String,
    pub password: String,
    pub role: Role,
}

/// Every field is optional. Without `users.manage` only `password` may be
/// set, for one's own account, with `current_password`.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct UpdateUserBody {
    pub username: Option<String>,
    pub password: Option<String>,
    pub current_password: Option<String>,
    pub role: Option<Role>,
    pub enabled: Option<bool>,
}

// -- User handlers --

/// GET /users
#[endpoint]
pub async fn list_users(depot: &mut Depot) -> Result<Json<Vec<UserDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let users = state.user_repo.list().await?;
    Ok(Json(users.into_iter().map(UserDto::from).collect()))
}

/// POST /users
#[endpoint(request_body = CreateUserBody)]
pub async fn create_user(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<UserDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: CreateUserBody = parse_body(req).await?;
    let username = body.username.trim().to_owned();
    if username.is_empty() {
        return Err(ApiError::bad_request("username must not be empty"));
    }
    check_password(&body.password)?;
    if state.user_repo.get_by_username(&username).await?.is_some() {
        return Err(ApiError::conflict(format!(
            "user {username} already exists"
        )));
    }
    let user = state
        .user_repo
        .create(CreateUser {
            username,
            password: body.password,
            role: body.role.into(),
        })
        .await?;
    Ok(Created(UserDto::from(user)))
}

/// GET /users/{id}
#[endpoint]
pub async fn get_user(req: &mut Request, depot: &mut Depot) -> Result<Json<UserDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    if !is_self(depot, id) && !caller_can(depot, Permission::UsersRead) {
        return Err(ApiError::missing_permission(Permission::UsersRead));
    }
    let user = state
        .user_repo
        .get(id)
        .await?
        .ok_or(vms_core::VmsError::UserNotFound(id))?;
    Ok(Json(UserDto::from(user)))
}

/// PATCH /users/{id}
#[endpoint(request_body = UpdateUserBody)]
pub async fn update_user(req: &mut Request, depot: &mut Depot) -> Result<Json<UserDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let body: UpdateUserBody = parse_body(req).await?;
    if let Some(password) = &body.password {
        check_password(password)?;
    }
    if edit_needs_current_password(
        caller_can(depot, Permission::UsersManage),
        is_self(depot, id),
        &body,
    )? {
        let user = state
            .user_repo
            .get(id)
            .await?
            .ok_or(vms_core::VmsError::UserNotFound(id))?;
        let current = body.current_password.as_deref().unwrap_or_default();
        if !verify_password(current, &user.password_hash) {
            return Err(ApiError::forbidden("the current password is wrong"));
        }
    }
    let username = body.username.map(|u| u.trim().to_owned());
    if username.as_deref() == Some("") {
        return Err(ApiError::bad_request("username must not be empty"));
    }
    let revoked_before = state
        .user_repo
        .get(id)
        .await?
        .and_then(|u| u.tokens_revoked_at);
    let user = state
        .user_repo
        .update(
            id,
            UpdateUser {
                username,
                password: body.password,
                role: body.role.map(Into::into),
                enabled: body.enabled,
            },
        )
        .await?;
    // The update revokes tokens on a new password, role or disable.
    if user.tokens_revoked_at != revoked_before {
        crate::routes::live::close_user_sessions(state, id, "account changed").await;
        state.cameras_changed();
    }
    Ok(Json(UserDto::from(user)))
}

/// DELETE /users/{id}
#[endpoint]
pub async fn delete_user(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    if is_self(depot, id) {
        return Err(ApiError::conflict("cannot delete your own account"));
    }
    state.user_repo.delete(id).await?;
    crate::routes::live::close_user_sessions(state, id, "account deleted").await;
    Ok(NoContent)
}

/// Whether the caller may make this edit: with `users.manage` any edit
/// (`Ok(false)`), else only their own password, giving the current one
/// (`Ok(true)`).
fn edit_needs_current_password(
    can_manage: bool,
    is_self: bool,
    body: &UpdateUserBody,
) -> Result<bool, ApiError> {
    if can_manage {
        return Ok(false);
    }
    let only_password = body.username.is_none() && body.role.is_none() && body.enabled.is_none();
    if is_self && only_password {
        Ok(true)
    } else {
        Err(ApiError::missing_permission(Permission::UsersManage))
    }
}

fn is_self(depot: &Depot, id: Uuid) -> bool {
    depot.obtain::<AuthClaims>().is_ok_and(|c| c.user_id == id)
}

// -- API key handlers --

/// POST /users/{id}/api-keys
#[endpoint(request_body = CreateApiKeyBody)]
pub async fn create_api_key(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<CreatedApiKeyDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let user_id = parse_id(req)?;
    require_self(depot, user_id)?;
    let body: CreateApiKeyBody = parse_body(req).await?;

    let created = state
        .api_key_repo
        .create(CreateApiKey {
            user_id,
            name: body.name,
        })
        .await?;

    Ok(Created(CreatedApiKeyDto {
        id: created.model.id,
        name: created.model.name,
        key: created.raw_key,
        created_at: created.model.created_at,
    }))
}

/// GET /users/{id}/api-keys
#[endpoint]
pub async fn list_api_keys(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<ApiKeyDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let user_id = parse_id(req)?;
    require_self(depot, user_id)?;

    let keys = state.api_key_repo.list_for_user(user_id).await?;
    Ok(Json(keys.into_iter().map(ApiKeyDto::from).collect()))
}

/// DELETE /users/{id}/api-keys/{key_id}
#[endpoint]
pub async fn delete_api_key(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let user_id = parse_id(req)?;
    require_self(depot, user_id)?;
    let key_id: Uuid = req
        .param::<String>("key_id")
        .unwrap_or_default()
        .parse()
        .map_err(|_| ApiError::bad_request("invalid key_id: expected UUID"))?;

    state.api_key_repo.delete(user_id, key_id).await?;
    Ok(NoContent)
}

/// Rejects the request unless the authenticated caller is managing their own keys.
fn require_self(depot: &Depot, user_id: Uuid) -> Result<(), ApiError> {
    let claims = depot
        .obtain::<AuthClaims>()
        .expect("AuthClaims not in depot, auth middleware did not run");
    if claims.user_id != user_id {
        return Err(ApiError::forbidden("cannot manage another user's API keys"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(json: serde_json::Value) -> UpdateUserBody {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn only_users_manage_edits_others_and_anyone_changes_their_own_password() {
        let password = body(serde_json::json!({"password": "new-password"}));
        let promote = body(serde_json::json!({"role": "admin"}));
        assert!(!edit_needs_current_password(true, false, &promote).unwrap());
        assert!(edit_needs_current_password(false, true, &password).unwrap());
        let denied = edit_needs_current_password(false, true, &promote).unwrap_err();
        assert_eq!(denied.status, StatusCode::FORBIDDEN);
        assert!(edit_needs_current_password(false, false, &password).is_err());
    }

    #[test]
    fn roles_are_named_in_lowercase_in_bodies() {
        let created: CreateUserBody = serde_json::from_value(
            serde_json::json!({"username": "op", "password": "12345678", "role": "operator"}),
        )
        .unwrap();
        assert_eq!(created.role, Role::Operator);
        assert!(serde_json::from_value::<CreateUserBody>(
            serde_json::json!({"username": "x", "password": "12345678", "role": "owner"})
        )
        .is_err());
    }
}
