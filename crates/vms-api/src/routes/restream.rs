use salvo::prelude::*;
use serde::Serialize;

use crate::{error::ApiError, state::AppState};

/// The site's credentials for RTSP restream URLs, which never carry them.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct RestreamCredentialsDto {
    pub username: String,
    pub password: String,
}

/// GET /restream/credentials
///
/// 404 when the restream server asks for no credentials.
#[endpoint]
pub async fn get_credentials(depot: &mut Depot) -> Result<Json<RestreamCredentialsDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let c = state
        .media_manager
        .restream_credentials()
        .ok_or_else(|| ApiError::not_found("the restream server asks for no credentials"))?;
    Ok(Json(RestreamCredentialsDto {
        username: c.username.clone(),
        password: c.password.clone(),
    }))
}
