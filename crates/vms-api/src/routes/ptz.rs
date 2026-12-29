//! PTZ control of cameras over ONVIF.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use salvo::http::StatusCode;
use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_core::action::PtzCommand;
use vms_media::onvif::{PtzCamera, PtzError};

use crate::{
    error::{parse_body, parse_id, ApiError},
    reply::{Created, NoContent},
    state::AppState,
};

/// A preset stored on the camera.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct PtzPresetDto {
    /// The camera's id for the preset, for `preset_token` in commands.
    pub token: String,
    pub name: Option<String>,
}

/// `POST /cameras/{id}/ptz/presets`: a new preset, or `preset_token`
/// overwritten. Both fields at most 64 characters.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct SavePresetBody {
    pub name: Option<String>,
    pub preset_token: Option<String>,
}

/// Where a camera's ONVIF device service is, and the credentials for it.
#[derive(Clone, PartialEq, Eq)]
struct Target {
    device_url: String,
    credentials: Option<(String, String)>,
}

/// Each camera's PTZ service, found once so a move is one request. An
/// entry is replaced when the camera's address or credentials change and
/// dropped when a request to it fails.
static SESSIONS: LazyLock<Mutex<HashMap<Uuid, (Target, PtzCamera)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// POST /cameras/{id}/ptz, with a `PtzCommand` body
///
/// Sends the command to the camera's ONVIF PTZ service, at
/// `extra_config.onvif_url` or else `http://<rtsp host>/onvif/device_service`,
/// with the camera's credentials. `absolute` and `relative` answer 501.
/// Errors carry a `code`: `onvif_unreachable`, `onvif_auth_failed` or
/// `onvif_refused` (502), `no_ptz` (422), `unknown_preset` (404).
#[endpoint(
    request_body = PtzCommand,
    status_codes(204, 400, 401, 403, 404, 422, 501, 502),
    responses((status_code = 501, description = "`absolute` and `relative` aren't supported"))
)]
pub async fn ptz(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let id = parse_id(req)?;
    let command: PtzCommand = parse_body(req).await?;
    check(&command)?;
    if matches!(
        command,
        PtzCommand::Absolute { .. } | PtzCommand::Relative { .. }
    ) {
        return Err(ApiError::with_code(
            StatusCode::NOT_IMPLEMENTED,
            "not_implemented",
            "absolute and relative moves are not supported; use continuous, stop or a preset",
        ));
    }
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let target = target(state, id).await?;
    run(id, &target, &command).await.map_err(ptz_error)?;
    Ok(NoContent)
}

/// POST /cameras/{id}/ptz/presets
///
/// Saves the camera's current position as a preset and answers it. Errors
/// as for `POST /cameras/{id}/ptz`.
#[endpoint(request_body = SavePresetBody, status_codes(201, 400, 401, 403, 404, 422, 502))]
pub async fn save_preset(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<PtzPresetDto>, ApiError> {
    let id = parse_id(req)?;
    let body: SavePresetBody = parse_body(req).await?;
    let name = body
        .name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty());
    if name.is_some_and(|n| n.chars().count() > 64) {
        return Err(ApiError::bad_request("name must be at most 64 characters"));
    }
    check_token(body.preset_token.as_deref())?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let target = target(state, id).await?;
    let cam = session(id, &target).await.map_err(ptz_error)?;
    let token = cam
        .set_preset(name, body.preset_token.as_deref())
        .await
        .inspect_err(|_| forget(id))
        .map_err(ptz_error)?;
    Ok(Created(PtzPresetDto {
        token,
        name: name.map(str::to_owned),
    }))
}

/// GET /cameras/{id}/ptz/presets
///
/// The presets stored on the camera, in the camera's order. Errors as for
/// `POST /cameras/{id}/ptz`.
#[endpoint(status_codes(200, 401, 403, 404, 422, 502))]
pub async fn list_presets(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<PtzPresetDto>>, ApiError> {
    let id = parse_id(req)?;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let target = target(state, id).await?;
    let cam = session(id, &target).await.map_err(ptz_error)?;
    let presets = cam
        .presets()
        .await
        .inspect_err(|_| forget(id))
        .map_err(ptz_error)?;
    Ok(Json(
        presets
            .into_iter()
            .map(|p| PtzPresetDto {
                token: p.token,
                name: p.name,
            })
            .collect(),
    ))
}

/// Rejects speeds outside -1..1, a bad timeout and a preset without an id.
fn check(command: &PtzCommand) -> Result<(), ApiError> {
    match command {
        PtzCommand::Continuous {
            pan,
            tilt,
            zoom,
            timeout_ms,
        } => {
            if [pan, tilt, zoom].iter().any(|v| !(-1.0..=1.0).contains(*v)) {
                return Err(ApiError::bad_request(
                    "pan, tilt and zoom must be from -1 to 1",
                ));
            }
            if timeout_ms.is_some_and(|t| !(1..=60_000).contains(&t)) {
                return Err(ApiError::bad_request("timeout_ms must be from 1 to 60000"));
            }
        }
        PtzCommand::Preset {
            preset_id: None,
            preset_token: None,
        } => {
            return Err(ApiError::bad_request(
                "preset_id or preset_token is required",
            ))
        }
        PtzCommand::Preset { preset_token, .. } => check_token(preset_token.as_deref())?,
        _ => {}
    }
    Ok(())
}

fn check_token(token: Option<&str>) -> Result<(), ApiError> {
    if token.is_some_and(|t| t.trim().is_empty() || t.len() > 64) {
        return Err(ApiError::bad_request(
            "preset_token must be 1 to 64 characters",
        ));
    }
    Ok(())
}

/// The camera's ONVIF address and credentials.
async fn target(state: &AppState, id: Uuid) -> Result<Target, ApiError> {
    let (camera, password) = state
        .camera_repo
        .get_decrypted(id)
        .await?
        .ok_or_else(|| ApiError::not_found("camera not found"))?;
    let configured = camera
        .extra_config
        .get("onvif_url")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|u| !u.is_empty());
    let device_url = match configured {
        Some(u) if u.starts_with("http://") || u.starts_with("https://") => u.to_owned(),
        Some(_) => {
            return Err(ApiError::bad_request(
                "extra_config.onvif_url must start with http:// or https://",
            ))
        }
        None => {
            let host = vms_core::rtsp_url::host(&camera.rtsp_url)
                .ok_or_else(|| ApiError::bad_request("the camera's rtsp_url has no host"))?;
            let host = if host.contains(':') {
                format!("[{host}]")
            } else {
                host
            };
            format!("http://{host}/onvif/device_service")
        }
    };
    Ok(Target {
        device_url,
        credentials: camera.username.zip(password),
    })
}

/// The camera's PTZ service, from the cache or found now.
async fn session(id: Uuid, target: &Target) -> Result<PtzCamera, PtzError> {
    let cached = SESSIONS
        .lock()
        .unwrap()
        .get(&id)
        .filter(|(t, _)| t == target)
        .map(|(_, cam)| cam.clone());
    if let Some(cam) = cached {
        return Ok(cam);
    }
    let creds = target
        .credentials
        .as_ref()
        .map(|(u, p)| (u.as_str(), p.as_str()));
    let cam = PtzCamera::connect(&target.device_url, creds).await?;
    SESSIONS
        .lock()
        .unwrap()
        .insert(id, (target.clone(), cam.clone()));
    Ok(cam)
}

fn forget(id: Uuid) {
    SESSIONS.lock().unwrap().remove(&id);
}

/// Sends one movement command.
async fn run(id: Uuid, target: &Target, command: &PtzCommand) -> Result<(), PtzError> {
    let cam = session(id, target).await?;
    let result = match command {
        PtzCommand::Continuous {
            pan,
            tilt,
            zoom,
            timeout_ms,
        } => {
            cam.continuous_move(
                *pan,
                *tilt,
                *zoom,
                timeout_ms.map(|ms| Duration::from_millis(u64::from(ms))),
            )
            .await
        }
        PtzCommand::Stop => cam.stop().await,
        PtzCommand::Preset {
            preset_id,
            preset_token,
        } => {
            let token = preset_token
                .clone()
                .or_else(|| preset_id.map(|n| n.to_string()))
                .unwrap_or_default();
            cam.goto_preset(&token).await
        }
        PtzCommand::Absolute { .. } | PtzCommand::Relative { .. } => unreachable!("refused above"),
    };
    if matches!(
        result,
        Err(PtzError::Unreachable(_) | PtzError::NotAuthorized)
    ) {
        forget(id);
    }
    result
}

fn ptz_error(e: PtzError) -> ApiError {
    let message = e.to_string();
    match e {
        PtzError::Unreachable(_) => {
            ApiError::with_code(StatusCode::BAD_GATEWAY, "onvif_unreachable", message)
        }
        PtzError::NotAuthorized => {
            ApiError::with_code(StatusCode::BAD_GATEWAY, "onvif_auth_failed", message)
        }
        PtzError::NoPtz => ApiError::with_code(StatusCode::UNPROCESSABLE_ENTITY, "no_ptz", message),
        PtzError::UnknownPreset(_) => {
            ApiError::with_code(StatusCode::NOT_FOUND, "unknown_preset", message)
        }
        PtzError::Refused(_) => {
            ApiError::with_code(StatusCode::BAD_GATEWAY, "onvif_refused", message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> PtzCommand {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn commands_parse_and_bad_values_are_refused() {
        assert!(check(&parse(
            r#"{"mode":"continuous","pan":0.5,"tilt":-1,"zoom":0}"#
        ))
        .is_ok());
        assert!(check(&parse(r#"{"mode":"stop"}"#)).is_ok());
        assert!(check(&parse(r#"{"mode":"preset","preset_id":2}"#)).is_ok());
        for bad in [
            r#"{"mode":"continuous","pan":1.5,"tilt":0,"zoom":0}"#,
            r#"{"mode":"continuous","pan":0,"tilt":0,"zoom":0,"timeout_ms":0}"#,
            r#"{"mode":"preset"}"#,
            r#"{"mode":"preset","preset_token":" "}"#,
        ] {
            assert!(check(&parse(bad)).is_err(), "{bad}");
        }
    }
}
