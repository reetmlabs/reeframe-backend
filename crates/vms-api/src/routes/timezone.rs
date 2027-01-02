use salvo::prelude::*;
use serde::{Deserialize, Serialize};

use vms_db::repos::camera::UpdateCamera;

use crate::{
    error::{parse_body, parse_id, ApiError},
    state::AppState,
};

/// Per-camera override of the global `[recordings] timezone`. `null` means
/// "no override, inherit the global default" (the server's zone when that is
/// not set).
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct CameraTimezoneDto {
    pub timezone: Option<String>,
}

/// `null` or an empty string clears the override (falls back to the global
/// default); omitting the field leaves the current override unchanged.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct UpdateCameraTimezoneBody {
    #[serde(default, deserialize_with = "crate::nullable::deserialize")]
    pub timezone: Option<Option<String>>,
}

/// Trims the zone and turns a blank one into a cleared override.
fn normalized(timezone: Option<Option<String>>) -> Option<Option<String>> {
    timezone.map(|zone| zone.map(|z| z.trim().to_owned()).filter(|z| !z.is_empty()))
}

fn to_dto(camera: vms_db::entities::camera::Model) -> CameraTimezoneDto {
    CameraTimezoneDto {
        timezone: camera.timezone,
    }
}

/// GET /cameras/{id}/timezone
#[endpoint]
pub async fn get_camera_timezone(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<CameraTimezoneDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let camera = state
        .camera_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("camera {id} not found")))?;
    Ok(Json(to_dto(camera)))
}

/// PATCH /cameras/{id}/timezone
#[endpoint(request_body = UpdateCameraTimezoneBody)]
pub async fn update_camera_timezone(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<CameraTimezoneDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let body: UpdateCameraTimezoneBody = parse_body(req).await?;

    let camera = state
        .camera_repo
        .update(
            id,
            UpdateCamera {
                name: None,
                description: None,
                rtsp_url: None,
                sub_rtsp_url: None,
                manufacturer: None,
                model: None,
                username: None,
                password: None,
                extra_config: None,
                ring_buffer_duration_secs: None,
                ring_buffer_storage: None,
                enabled: None,
                retention_days: None,
                retention_disk_threshold_percent: None,
                timezone: normalized(body.timezone),
                motion_detection_enabled: None,
                thumbnails_enabled: None,
                live_view_stream: None,
                motion_detection_mode: None,
                groups: None,
            },
        )
        .await?;
    state.cameras_changed();

    Ok(Json(to_dto(camera)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn patch(json: &str) -> Option<Option<String>> {
        normalized(
            serde_json::from_str::<UpdateCameraTimezoneBody>(json)
                .unwrap()
                .timezone,
        )
    }

    #[test]
    fn null_or_blank_clears_the_zone_and_a_missing_field_keeps_it() {
        assert_eq!(patch(r#"{"timezone":null}"#), Some(None));
        assert_eq!(patch(r#"{"timezone":"  "}"#), Some(None));
        assert_eq!(patch("{}"), None);
        assert_eq!(
            patch(r#"{"timezone":" Asia/Kolkata "}"#),
            Some(Some("Asia/Kolkata".into()))
        );
    }
}
