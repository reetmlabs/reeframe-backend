//! Which cameras WebRTC sessions may open: every enabled one, opened on
//! demand when a session asks for it.

use uuid::Uuid;
use vms_core::rtsp_url::with_credentials;
use vms_db::CameraRepo;
use vms_media::MediaManager;

/// Offers the camera to live sessions if it is enabled, withdraws it if not
/// or if it is gone.
pub async fn sync(cameras: &CameraRepo, media: &MediaManager, camera_id: Uuid) {
    let found = match cameras.get_decrypted(camera_id).await {
        Ok(found) => found,
        Err(e) => {
            tracing::warn!(camera_id = %camera_id, error = %e, "Cannot read the camera for live sessions");
            return;
        }
    };
    match found {
        Some((cam, password)) if cam.enabled => {
            let user = cam.username.as_deref();
            let main = with_credentials(&cam.rtsp_url, user, password.as_deref());
            let sub = cam
                .sub_rtsp_url
                .as_deref()
                .map(|sub| with_credentials(sub, user, password.as_deref()));
            media.offer_camera(camera_id, &main, sub.as_deref()).await;
        }
        _ => media.withdraw_camera(camera_id),
    }
}

/// Offers every enabled camera, at startup.
pub async fn sync_all(cameras: &CameraRepo, media: &MediaManager) {
    let list = match cameras.list().await {
        Ok(list) => list,
        Err(e) => {
            tracing::warn!(error = %e, "Cannot list the cameras for live sessions");
            return;
        }
    };
    for cam in list.into_iter().filter(|c| c.enabled) {
        sync(cameras, media, cam.id).await;
    }
}
