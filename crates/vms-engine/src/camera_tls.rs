//! Pins `rtsps://` cameras that weren't reachable when they were saved, on
//! their first successful TLS handshake, and says clearly when a pinned
//! camera presents another certificate (the engine refuses it).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;
use vms_db::repos::camera::UpdateCamera;
use vms_db::repos::CameraRepo;
use vms_media::camera_tls::{fetch_fingerprint, pin_of, same_fingerprint, with_pin, Pin};
use vms_media::MediaManager;

/// How long one camera's handshake may take.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(4);

/// Checks the cameras every `every`, from now on.
pub async fn run(cameras: CameraRepo, media: Arc<MediaManager>, every: Duration) {
    let mut warned = HashSet::new();
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        pass(&cameras, &media, &mut warned).await;
    }
}

/// One round over the enabled cameras. `warned` keeps the (camera,
/// fingerprint) pairs already reported as changed, so each is logged once.
pub async fn pass(
    cameras: &CameraRepo,
    media: &MediaManager,
    warned: &mut HashSet<(Uuid, String)>,
) {
    let list = match cameras.list().await {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!(error = %e, "Camera certificate check: cannot list cameras");
            return;
        }
    };
    for cam in list.into_iter().filter(|c| c.enabled) {
        let status = media.camera_status(cam.id);
        let tls_failing = status.down_since.is_some()
            && status
                .last_error
                .as_deref()
                .is_some_and(|e| e.contains("TLS") || e.contains("certificate"));
        let main = check(cam.id, &cam.rtsp_url, tls_failing, warned).await;
        let sub = match cam.sub_rtsp_url.as_deref() {
            Some(url) => check(cam.id, url, tls_failing, warned).await,
            None => None,
        };
        if main.is_none() && sub.is_none() {
            continue;
        }
        if let Err(e) = save(
            cameras,
            media,
            cam.id,
            (&cam.rtsp_url, main),
            (cam.sub_rtsp_url.as_deref(), sub),
        )
        .await
        {
            tracing::warn!(camera_id = %cam.id, error = %e, "Cannot save the camera's pinned certificate");
        }
    }
}

/// The URL with its pin when `url` is unpinned and the camera answers now.
/// A pinned camera failing on TLS is checked for a changed certificate.
async fn check(
    camera_id: Uuid,
    url: &str,
    tls_failing: bool,
    warned: &mut HashSet<(Uuid, String)>,
) -> Option<String> {
    match pin_of(url) {
        Pin::Unpinned => {
            let fp = fetch_fingerprint(url, HANDSHAKE_TIMEOUT).await.ok()?;
            tracing::info!(camera_id = %camera_id, fingerprint = %fp, "Pinned the camera's TLS certificate on first connect");
            Some(with_pin(url, &fp))
        }
        Pin::Pinned(pin) if tls_failing => {
            let seen = fetch_fingerprint(url, HANDSHAKE_TIMEOUT).await.ok()?;
            if !same_fingerprint(&seen, &pin) && warned.insert((camera_id, seen.clone())) {
                tracing::warn!(
                    camera_id = %camera_id,
                    pinned = %pin,
                    presented = %seen,
                    "The camera presents a different TLS certificate than the pinned one, so it is refused. If the camera's certificate was replaced on purpose, remove #fingerprint= from its URL to pin the new one"
                );
            }
            None
        }
        _ => None,
    }
}

/// Stores the pinned URLs, unless the camera's URLs changed meanwhile, and
/// hands them to the running camera or to the live-session offer.
async fn save(
    cameras: &CameraRepo,
    media: &MediaManager,
    id: Uuid,
    (main_was, main): (&str, Option<String>),
    (sub_was, sub): (Option<&str>, Option<String>),
) -> Result<(), vms_core::VmsError> {
    let Some(now) = cameras.get(id).await? else {
        return Ok(());
    };
    if now.rtsp_url != main_was || now.sub_rtsp_url.as_deref() != sub_was {
        return Ok(());
    }
    cameras
        .update(
            id,
            UpdateCamera {
                rtsp_url: main,
                sub_rtsp_url: sub.map(Some),
                ..Default::default()
            },
        )
        .await?;
    if media.is_running(id) {
        if let Some((cam, password)) = cameras.get_decrypted(id).await? {
            let with = |u: &str| {
                vms_core::rtsp_url::with_credentials(
                    u,
                    cam.username.as_deref(),
                    password.as_deref(),
                )
            };
            let sub = cam.sub_rtsp_url.as_deref().map(with);
            media
                .set_stream_urls(id, &with(&cam.rtsp_url), sub.as_deref())
                .await;
        }
    } else {
        crate::live_offer::sync(cameras, media, id).await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use sea_orm_migration::MigratorTrait;
    use vms_db::entities::camera::{LiveViewStream, MotionDetectionMode, RingBufferStorage};
    use vms_db::repos::camera::CreateCamera;
    use vms_db::{Crypto, Migrator};
    use vms_media::camera_tls::fingerprint;
    use vms_media::{MediaConfig, RestreamTls};

    use super::*;
    use crate::test_support::ScratchDir;

    fn camera(url: &str) -> CreateCamera {
        CreateCamera {
            name: "cam".into(),
            description: None,
            rtsp_url: url.into(),
            sub_rtsp_url: None,
            manufacturer: None,
            model: None,
            username: None,
            password: None,
            extra_config: serde_json::json!({}),
            ring_buffer_duration_secs: 30,
            ring_buffer_storage: RingBufferStorage::Memory,
            enabled: true,
            motion_detection_enabled: false,
            thumbnails_enabled: false,
            live_view_stream: LiveViewStream::Main,
            motion_detection_mode: MotionDetectionMode::Keyframes,
            groups: Vec::new(),
        }
    }

    /// A media manager whose RTSPS restream stands in for an `rtsps://`
    /// camera, and that certificate's fingerprint.
    fn rtsps_camera(dir: &ScratchDir) -> (Arc<MediaManager>, String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let pin = fingerprint(cert.der());
        let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let media = MediaManager::new(
            MediaConfig {
                recording_dir: dir.0.clone(),
                rtsp_bind: "127.0.0.1:0".into(),
                restream_tls: Some(RestreamTls {
                    fingerprint_sha256: pin.clone(),
                    allow_outside: false,
                    cert_pem: cert.pem(),
                    key_pem: key.serialize_pem(),
                }),
                ..Default::default()
            },
            event_tx,
            chunk_tx,
            live_tx,
        )
        .unwrap();
        let addr = media.rtsp_addr();
        (
            Arc::new(media),
            format!("rtsps://127.0.0.1:{}/cam", addr.port()),
            pin,
        )
    }

    #[tokio::test]
    async fn unpinned_rtsps_cameras_are_pinned_and_others_left_alone() {
        let dir = ScratchDir::new();
        let (media, url, pin) = rtsps_camera(&dir);
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        let repo = CameraRepo::new(db, Crypto::from_key([3u8; 32]));
        let unpinned = repo.create(camera(&url)).await.unwrap();
        let any = repo
            .create(camera(&format!("{url}#verify=0")))
            .await
            .unwrap();
        let plain = repo.create(camera("rtsp://127.0.0.1:1/x")).await.unwrap();
        let offline = repo.create(camera("rtsps://127.0.0.1:1/x")).await.unwrap();

        pass(&repo, &media, &mut HashSet::new()).await;
        let url_of = |id| {
            let repo = repo.clone();
            async move { repo.get(id).await.unwrap().unwrap().rtsp_url }
        };
        assert_eq!(
            url_of(unpinned.id).await,
            format!("{url}#fingerprint={pin}")
        );
        assert_eq!(
            media.offered_main_url(unpinned.id),
            Some(format!("{url}#fingerprint={pin}")),
            "live sessions get the pinned URL"
        );
        assert_eq!(url_of(any.id).await, format!("{url}#verify=0"));
        assert_eq!(url_of(plain.id).await, "rtsp://127.0.0.1:1/x");
        assert_eq!(
            url_of(offline.id).await,
            "rtsps://127.0.0.1:1/x",
            "pinned later"
        );
        media.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_pinned_camera_with_another_certificate_is_reported_once() {
        let dir = ScratchDir::new();
        let (media, url, pin) = rtsps_camera(&dir);
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        let repo = CameraRepo::new(db, Crypto::from_key([3u8; 32]));
        let wrong = format!("{}00", &pin[..pin.len() - 2]);
        let pinned_url = format!("{url}#fingerprint={wrong}");
        let cam = repo.create(camera(&pinned_url)).await.unwrap();
        media.hold_live(cam.id, &pinned_url, None).await.unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while media.camera_status(cam.id).down_since.is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "the stream never failed"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let error = media.camera_status(cam.id).last_error.unwrap_or_default();
        assert!(error.contains("TLS"), "{error}");

        let mut warned = HashSet::new();
        pass(&repo, &media, &mut warned).await;
        pass(&repo, &media, &mut warned).await;
        assert_eq!(warned.len(), 1);
        assert!(warned.contains(&(cam.id, pin)));
        assert_eq!(
            repo.get(cam.id).await.unwrap().unwrap().rtsp_url,
            pinned_url,
            "never re-pinned"
        );
        media.shutdown().await.unwrap();
    }
}
