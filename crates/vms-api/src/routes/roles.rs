//! The role editor: the four fixed roles for everyone with `users.read`, and
//! custom roles through [`vms_core::rbac::CustomRoles`], which Community
//! answers with `pro_required` (feature `roles.custom`).

use salvo::prelude::*;
use vms_core::rbac::{Role, RoleInfo, RoleRequest};

use crate::{
    error::{parse_body, ApiError},
    reply::{Created, NoContent},
    state::AppState,
};

/// GET /roles: the fixed roles, then any custom ones.
#[endpoint]
pub async fn list_roles(depot: &mut Depot) -> Result<Json<Vec<RoleInfo>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let mut roles: Vec<RoleInfo> = Role::ALL.into_iter().map(Role::info).collect();
    roles.extend(state.custom_roles.list().await?);
    Ok(Json(roles))
}

/// GET /roles/{id}
#[endpoint(parameters(("id" = String, Path, description = "A role id: admin, auditor, operator, viewer, or a custom role's id.")))]
pub async fn get_role(req: &mut Request, depot: &mut Depot) -> Result<Json<RoleInfo>, ApiError> {
    let id = role_id(req)?;
    if let Some(role) = Role::parse(&id) {
        return Ok(Json(role.info()));
    }
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    state
        .custom_roles
        .list()
        .await?
        .into_iter()
        .find(|r| r.id == id)
        .map(Json)
        .ok_or_else(|| ApiError::not_found("role not found"))
}

/// POST /roles
#[endpoint(request_body = RoleRequest)]
pub async fn create_role(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<RoleInfo>, ApiError> {
    let body: RoleRequest = parse_body(req).await?;
    check(&body)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let role = state.custom_roles.create(body).await?;
    Ok(Created(role))
}

/// PATCH /roles/{id}
#[endpoint(request_body = RoleRequest, parameters(("id" = String, Path, description = "A role id: admin, auditor, operator, viewer, or a custom role's id.")))]
pub async fn update_role(req: &mut Request, depot: &mut Depot) -> Result<Json<RoleInfo>, ApiError> {
    let id = changeable_id(req)?;
    let body: RoleRequest = parse_body(req).await?;
    check(&body)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    Ok(Json(state.custom_roles.update(&id, body).await?))
}

/// DELETE /roles/{id}
#[endpoint(parameters(("id" = String, Path, description = "A role id: admin, auditor, operator, viewer, or a custom role's id.")))]
pub async fn delete_role(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let id = changeable_id(req)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    state.custom_roles.delete(&id).await?;
    Ok(NoContent)
}

fn role_id(req: &Request) -> Result<String, ApiError> {
    req.param::<String>("id")
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| ApiError::bad_request("missing role id"))
}

/// The id of a role that may be changed: not one of the fixed four.
fn changeable_id(req: &Request) -> Result<String, ApiError> {
    let id = role_id(req)?;
    if Role::parse(&id).is_some() {
        return Err(ApiError::conflict(
            "the four built-in roles can't be changed",
        ));
    }
    Ok(id)
}

fn check(body: &RoleRequest) -> Result<(), ApiError> {
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 64 {
        return Err(ApiError::bad_request("name: 1 to 64 characters"));
    }
    if Role::parse(name).is_some() {
        return Err(ApiError::conflict("a built-in role has this name"));
    }
    Ok(())
}
