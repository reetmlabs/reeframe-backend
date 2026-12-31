use salvo::prelude::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use vms_db::{
    entities::camera::{
        self, CameraStreams, LiveViewStream, MotionDetectionMode, RingBufferStorage,
    },
    repos::camera::{CreateCamera, UpdateCamera},
};
use vms_media::{MotionMode, StreamQuality};

use crate::{
    error::{parse_body, parse_id, ApiError},
    reply::{Created, NoContent},
    state::AppState,
};

// -- Response DTO --

/// Camera as returned by the API. `password_enc` is never exposed.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct CameraDto {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub rtsp_url: String,
    /// Optional camera sub-stream URL used as the restream source (low-res).
    pub sub_rtsp_url: Option<String>,
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub username: Option<String>,
    pub extra_config: serde_json::Value,
    pub ring_buffer_duration_secs: i32,
    pub ring_buffer_storage: RingBufferStorage,
    pub enabled: bool,
    /// `true` if the camera's main stream is open (live does not imply
    /// recording; see `recording`).
    pub live: bool,
    /// `true` if a recording branch is currently attached and writing to
    /// disk. Implies `live`.
    pub recording: bool,
    /// Persisted operator intent, set only by `recording/start`/`stop`. It can
    /// be `true` while `recording` is `false` (camera unreachable or
    /// reconnecting), which means the daemon is trying to record but not
    /// currently succeeding, as opposed to an operator having stopped it.
    pub desired_recording: bool,
    /// Whether motion detection runs while the camera is live. A pipeline
    /// with an `Event` trigger on this camera keeps it running anyway.
    pub motion_detection_enabled: bool,
    /// Which frames motion detection decodes: `keyframes` (default) or `full`.
    pub motion_detection_mode: MotionDetectionMode,
    /// Read-only. The mode motion detection actually uses, `null` while it is
    /// not running. A `keyframes` camera shows `full` while its keyframes are
    /// more than 4 s apart.
    pub effective_motion_mode: Option<MotionDetectionMode>,
    /// Whether scrub-preview thumbnails are captured while the camera records.
    pub thumbnails_enabled: bool,
    /// Which stream live view restreams by default (`sub` falls back to `main`
    /// when the camera has no sub stream).
    pub live_view_stream: LiveViewStream,
    /// Main-quality (full resolution) RTSP restream URL, intended for
    /// full-screen live view. `null` until that restream is started.
    pub main_restream_url: Option<String>,
    /// Sub-quality (low resolution) RTSP restream URL, intended for tile/grid
    /// live view. `null` until that restream is started, or if the camera has
    /// no `sub_rtsp_url` configured.
    pub sub_restream_url: Option<String>,
    /// Group names the camera is in, for grouping and filtering in the app.
    pub groups: Vec<String>,
    /// Codec and picture size the media engine last saw on the main and sub
    /// stream, with when. Each is `null` until that stream was opened once;
    /// the values stay while the camera is offline.
    pub streams: CameraStreams,
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
    pub updated_at: chrono::DateTime<chrono::FixedOffset>,
}

impl CameraDto {
    fn from_model(
        m: camera::Model,
        live: bool,
        recording: bool,
        main_restream_url: Option<String>,
        sub_restream_url: Option<String>,
        effective_motion_mode: Option<MotionMode>,
    ) -> Self {
        let groups = m.group_names();
        let streams = m.streams();
        Self {
            groups,
            streams,
            id: m.id,
            name: m.name,
            description: m.description,
            rtsp_url: m.rtsp_url,
            sub_rtsp_url: m.sub_rtsp_url,
            manufacturer: m.manufacturer,
            model: m.model,
            username: m.username,
            extra_config: m.extra_config,
            ring_buffer_duration_secs: m.ring_buffer_duration_secs,
            ring_buffer_storage: m.ring_buffer_storage,
            enabled: m.enabled,
            live,
            recording,
            desired_recording: m.desired_recording,
            motion_detection_enabled: m.motion_detection_enabled,
            motion_detection_mode: m.motion_detection_mode,
            effective_motion_mode: effective_motion_mode.map(stored_motion_mode),
            thumbnails_enabled: m.thumbnails_enabled,
            live_view_stream: m.live_view_stream,
            main_restream_url,
            sub_restream_url,
            created_at: m.created_at,
            updated_at: m.updated_at,
        }
    }
}

// -- Request bodies --

#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct CreateCameraBody {
    pub name: String,
    pub description: Option<String>,
    pub rtsp_url: String,
    pub sub_rtsp_url: Option<String>,
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub extra_config: Option<serde_json::Value>,
    pub ring_buffer_duration_secs: Option<i32>,
    pub ring_buffer_storage: Option<RingBufferStorage>,
    pub enabled: Option<bool>,
    pub motion_detection_enabled: Option<bool>,
    pub motion_detection_mode: Option<MotionDetectionMode>,
    pub thumbnails_enabled: Option<bool>,
    pub live_view_stream: Option<LiveViewStream>,
    /// Group names. Names are trimmed and kept once each.
    pub groups: Option<Vec<String>>,
}

/// All fields are optional; only supplied fields are updated.
/// Clearing a nullable field to `null` is not supported; omit a field to leave it unchanged.
/// Moving `rtsp_url` or `sub_rtsp_url` to a host the camera didn't use before
/// needs `password` in the same request when one is stored; otherwise `400`.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct UpdateCameraBody {
    pub name: Option<String>,
    pub description: Option<String>,
    pub rtsp_url: Option<String>,
    pub sub_rtsp_url: Option<String>,
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub extra_config: Option<serde_json::Value>,
    pub ring_buffer_duration_secs: Option<i32>,
    pub ring_buffer_storage: Option<RingBufferStorage>,
    pub enabled: Option<bool>,
    pub motion_detection_enabled: Option<bool>,
    pub motion_detection_mode: Option<MotionDetectionMode>,
    pub thumbnails_enabled: Option<bool>,
    pub live_view_stream: Option<LiveViewStream>,
    /// Replaces the group names; `[]` removes the camera from every group.
    pub groups: Option<Vec<String>>,
}

/// What `POST /cameras/probe` tests. Credentials are optional, as on
/// `POST /cameras`, and never stored, logged or returned.
#[derive(Deserialize, salvo::oapi::ToSchema)]
pub struct ProbeCameraBody {
    /// An `rtsp://` or `rtsps://` URL.
    pub rtsp_url: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

/// The codec and picture size of the probed stream's first keyframe.
#[derive(Serialize, salvo::oapi::ToSchema)]
pub struct ProbeCameraDto {
    /// `H264`, `H265` or `AV1`.
    pub codec: String,
    pub width: u32,
    pub height: u32,
    /// `true` when a camera already had this stream open and it answered,
    /// so the camera got no extra session.
    pub shared: bool,
    /// For `rtsps://`: the SHA-256 of the camera's certificate the probe
    /// accepted, the given `#fingerprint=` or the one it presented now.
    /// Saving the camera pins the same one.
    pub tls_fingerprint: Option<String>,
}

/// How long a probe waits for the first keyframe.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);

// -- Internal helpers --

/// How long saving a camera waits for its TLS handshake when pinning.
const PIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(4);

/// `url` with the camera's certificate pinned when it is `rtsps://` with no
/// pin yet and the camera answers now. A camera that doesn't answer is
/// pinned later, on its first successful connect.
async fn pin_on_first_use(url: String) -> String {
    use vms_media::camera_tls::{fetch_fingerprint, pin_of, with_pin, Pin};
    if pin_of(&url) != Pin::Unpinned {
        return url;
    }
    match fetch_fingerprint(&url, PIN_TIMEOUT).await {
        Ok(fp) => {
            tracing::info!(host = ?vms_core::rtsp_url::host(&url), fingerprint = %fp, "Pinned the camera's TLS certificate");
            with_pin(&url, &fp)
        }
        Err(e) => {
            tracing::info!(host = ?vms_core::rtsp_url::host(&url), error = %e, "Camera certificate not pinned yet");
            url
        }
    }
}

use vms_core::rtsp_url::with_credentials as build_rtsp_url;

/// Refuses to keep the stored password when the camera's address moves to a
/// host it didn't use before, so it isn't sent to a server nobody entered it
/// for.
fn check_password_follows_host(
    existing: &camera::Model,
    body: &UpdateCameraBody,
) -> Result<(), ApiError> {
    if existing.password_enc.is_none() {
        return Ok(());
    }
    let mut before = vec![existing.rtsp_url.as_str()];
    before.extend(existing.sub_rtsp_url.as_deref());
    let mut after = vec![body.rtsp_url.as_deref().unwrap_or(&existing.rtsp_url)];
    after.extend(
        body.sub_rtsp_url
            .as_deref()
            .or(existing.sub_rtsp_url.as_deref()),
    );
    if vms_core::rtsp_url::moves_to_new_host(&before, &after) {
        return Err(ApiError::bad_request(
            "the camera address points at a new host; send the camera password again",
        ));
    }
    Ok(())
}

/// Resolve a decrypted camera row's main and optional sub-stream RTSP URLs
/// with credentials injected. Used by every handler that may start or update
/// the camera's live pipeline.
fn resolve_camera_urls(camera: &camera::Model, password: Option<&str>) -> (String, Option<String>) {
    let rtsp_url = build_rtsp_url(&camera.rtsp_url, camera.username.as_deref(), password);
    let sub_rtsp_url = camera
        .sub_rtsp_url
        .as_deref()
        .map(|sub| build_rtsp_url(sub, camera.username.as_deref(), password));
    (rtsp_url, sub_rtsp_url)
}

// -- Handlers --

/// GET /cameras
#[endpoint(parameters(
    ("group" = Option<String>, Query, description = "Only cameras in this group (exact name)."),
))]
pub async fn list_cameras(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<Vec<CameraDto>>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let group = req.query::<String>("group");
    let cameras = state.camera_repo.list().await?;
    let dtos = cameras
        .into_iter()
        .filter(|m| {
            group
                .as_deref()
                .is_none_or(|g| m.group_names().iter().any(|n| n == g.trim()))
        })
        .map(|m| {
            let live = state.media_manager.is_running(m.id);
            let recording = state.media_manager.is_recording(m.id);
            let main_restream_url = state.media_manager.restream_url(m.id, StreamQuality::Main);
            let sub_restream_url = state.media_manager.restream_url(m.id, StreamQuality::Sub);
            let effective_motion_mode = state.media_manager.effective_motion_mode(m.id);
            CameraDto::from_model(
                m,
                live,
                recording,
                main_restream_url,
                sub_restream_url,
                effective_motion_mode,
            )
        })
        .collect();
    Ok(Json(dtos))
}

/// POST /cameras
#[endpoint(request_body = CreateCameraBody)]
pub async fn create_camera(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Created<CameraDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: CreateCameraBody = parse_body(req).await?;
    let rtsp_url = pin_on_first_use(body.rtsp_url).await;
    let sub_rtsp_url = match body.sub_rtsp_url {
        Some(u) => Some(pin_on_first_use(u).await),
        None => None,
    };

    let input = CreateCamera {
        name: body.name,
        description: body.description,
        rtsp_url,
        sub_rtsp_url,
        manufacturer: body.manufacturer,
        model: body.model,
        username: body.username,
        password: body.password,
        extra_config: body.extra_config.unwrap_or_else(|| serde_json::json!({})),
        ring_buffer_duration_secs: body.ring_buffer_duration_secs.unwrap_or(300),
        ring_buffer_storage: body
            .ring_buffer_storage
            .unwrap_or(RingBufferStorage::Memory),
        enabled: body.enabled.unwrap_or(true),
        motion_detection_enabled: body.motion_detection_enabled.unwrap_or(false),
        thumbnails_enabled: body.thumbnails_enabled.unwrap_or(false),
        live_view_stream: body.live_view_stream.unwrap_or(LiveViewStream::Sub),
        motion_detection_mode: body
            .motion_detection_mode
            .unwrap_or(MotionDetectionMode::Keyframes),
        groups: body.groups.unwrap_or_default(),
    };

    let camera = state.camera_repo.create(input).await?;
    state.cameras_changed();
    vms_engine::live_offer::sync(&state.camera_repo, &state.media_manager, camera.id).await;
    state
        .media_manager
        .set_motion_detection_mode(camera.id, media_motion_mode(camera.motion_detection_mode))
        .await;
    state
        .media_manager
        .set_motion_detection_enabled(camera.id, camera.motion_detection_enabled)
        .await;
    state
        .media_manager
        .set_thumbnails_enabled(camera.id, camera.thumbnails_enabled)
        .await;
    let effective_motion_mode = state.media_manager.effective_motion_mode(camera.id);
    Ok(Created(CameraDto::from_model(
        camera,
        false,
        false,
        None,
        None,
        effective_motion_mode,
    )))
}

/// POST /cameras/probe
///
/// Opens the stream, waits up to 8 s for a keyframe and answers its codec
/// and size, then closes it; nothing is stored. A URL a running camera has
/// open answers from that stream. Errors carry a `code`: `connect_failed`
/// (502), `auth_failed`, `no_video` and `unsupported_codec` (422), `timeout`
/// (504).
#[endpoint(request_body = ProbeCameraBody)]
pub async fn probe_camera(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<ProbeCameraDto>, ApiError> {
    use salvo::http::StatusCode;
    use vms_media::ProbeError;
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let body: ProbeCameraBody = parse_body(req).await?;
    let url = body.rtsp_url.trim();
    if !(url.starts_with("rtsp://") || url.starts_with("rtsps://")) {
        return Err(ApiError::bad_request(
            "rtsp_url must start with rtsp:// or rtsps://",
        ));
    }
    // An unpinned rtsps:// camera is read with the certificate it presents
    // now, which the reply names so the app can show it.
    let pinned;
    let url = match vms_media::camera_tls::pin_of(url) {
        vms_media::camera_tls::Pin::Unpinned => {
            let fp = vms_media::camera_tls::fetch_fingerprint(url, PIN_TIMEOUT)
                .await
                .map_err(|e| ApiError::with_code(StatusCode::BAD_GATEWAY, "connect_failed", e))?;
            pinned = vms_media::camera_tls::with_pin(url, &fp);
            pinned.as_str()
        }
        _ => url,
    };
    let tls_fingerprint = match vms_media::camera_tls::pin_of(url) {
        vms_media::camera_tls::Pin::Pinned(fp) => Some(fp),
        _ => None,
    };
    let full = build_rtsp_url(url, body.username.as_deref(), body.password.as_deref());
    // Engine messages may quote the URL; keep the password out of the reply.
    let scrub = |msg: String| match body.password.as_deref().filter(|p| !p.is_empty()) {
        Some(p) => msg.replace(&full, url).replace(p, "***"),
        None => msg,
    };
    match state.media_manager.probe(&full, PROBE_TIMEOUT).await {
        Ok(r) => Ok(Json(ProbeCameraDto {
            codec: r.codec,
            width: r.width,
            height: r.height,
            shared: r.shared,
            tls_fingerprint,
        })),
        Err(ProbeError::Connect(m)) => Err(ApiError::with_code(
            StatusCode::BAD_GATEWAY,
            "connect_failed",
            scrub(m),
        )),
        Err(ProbeError::Auth(m)) => Err(ApiError::with_code(
            StatusCode::UNPROCESSABLE_ENTITY,
            "auth_failed",
            scrub(m),
        )),
        Err(ProbeError::NoVideo(m)) => Err(ApiError::with_code(
            StatusCode::UNPROCESSABLE_ENTITY,
            "no_video",
            scrub(m),
        )),
        Err(ProbeError::UnsupportedCodec(c)) => Err(ApiError::with_code(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_codec",
            format!("the stream's video is {c}; H.264, H.265 and AV1 are supported"),
        )),
        Err(ProbeError::Timeout) => Err(ApiError::with_code(
            StatusCode::GATEWAY_TIMEOUT,
            "timeout",
            "no video keyframe arrived within 8 seconds",
        )),
        Err(ProbeError::Engine(m)) => Err(ApiError::bad_request(scrub(m))),
    }
}

/// GET /cameras/{id}
#[endpoint]
pub async fn get_camera(req: &mut Request, depot: &mut Depot) -> Result<Json<CameraDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let camera = state
        .camera_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("camera {id} not found")))?;
    let live = state.media_manager.is_running(id);
    let recording = state.media_manager.is_recording(id);
    let main_restream_url = state.media_manager.restream_url(id, StreamQuality::Main);
    let sub_restream_url = state.media_manager.restream_url(id, StreamQuality::Sub);
    Ok(Json(CameraDto::from_model(
        camera,
        live,
        recording,
        main_restream_url,
        sub_restream_url,
        state.media_manager.effective_motion_mode(id),
    )))
}

/// PATCH /cameras/{id}
#[endpoint(request_body = UpdateCameraBody)]
pub async fn update_camera(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<CameraDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let body: UpdateCameraBody = parse_body(req).await?;
    if body.password.is_none() && (body.rtsp_url.is_some() || body.sub_rtsp_url.is_some()) {
        if let Some(existing) = state.camera_repo.get(id).await? {
            check_password_follows_host(&existing, &body)?;
        }
    }
    let rtsp_url = match body.rtsp_url {
        Some(u) => Some(pin_on_first_use(u).await),
        None => None,
    };
    let sub_rtsp_url = match body.sub_rtsp_url {
        Some(u) => Some(pin_on_first_use(u).await),
        None => None,
    };
    let urls_changed = rtsp_url.is_some()
        || sub_rtsp_url.is_some()
        || body.username.is_some()
        || body.password.is_some();
    let offer_changed = urls_changed || body.enabled.is_some();

    let input = UpdateCamera {
        name: body.name,
        description: body.description.map(Some),
        rtsp_url,
        sub_rtsp_url: sub_rtsp_url.map(Some),
        manufacturer: body.manufacturer.map(Some),
        model: body.model.map(Some),
        username: body.username.map(Some),
        password: body.password.map(Some),
        extra_config: body.extra_config,
        ring_buffer_duration_secs: body.ring_buffer_duration_secs,
        ring_buffer_storage: body.ring_buffer_storage,
        enabled: body.enabled,
        retention_days: None,
        retention_disk_threshold_percent: None,
        timezone: None,
        motion_detection_enabled: body.motion_detection_enabled,
        thumbnails_enabled: body.thumbnails_enabled,
        live_view_stream: body.live_view_stream,
        motion_detection_mode: body.motion_detection_mode,
        groups: body.groups,
    };

    let camera = state.camera_repo.update(id, input).await?;
    state.cameras_changed();
    if urls_changed && state.media_manager.is_running(id) {
        if let Some((camera, password)) = state.camera_repo.get_decrypted(id).await? {
            let (rtsp_url, sub_rtsp_url) = resolve_camera_urls(&camera, password.as_deref());
            state
                .media_manager
                .set_stream_urls(id, &rtsp_url, sub_rtsp_url.as_deref())
                .await;
        }
    }
    if offer_changed {
        vms_engine::live_offer::sync(&state.camera_repo, &state.media_manager, id).await;
    }
    if body.motion_detection_mode.is_some() {
        state
            .media_manager
            .set_motion_detection_mode(id, media_motion_mode(camera.motion_detection_mode))
            .await;
    }
    if body.motion_detection_enabled.is_some() {
        state
            .media_manager
            .set_motion_detection_enabled(id, camera.motion_detection_enabled)
            .await;
    }
    if body.thumbnails_enabled.is_some() {
        state
            .media_manager
            .set_thumbnails_enabled(id, camera.thumbnails_enabled)
            .await;
    }
    let live = state.media_manager.is_running(id);
    let recording = state.media_manager.is_recording(id);
    let main_restream_url = state.media_manager.restream_url(id, StreamQuality::Main);
    let sub_restream_url = state.media_manager.restream_url(id, StreamQuality::Sub);
    Ok(Json(CameraDto::from_model(
        camera,
        live,
        recording,
        main_restream_url,
        sub_restream_url,
        state.media_manager.effective_motion_mode(id),
    )))
}

/// DELETE /cameras/{id}
#[endpoint]
pub async fn delete_camera(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;

    if state.media_manager.is_running(id) {
        state.media_manager.stop_live(id).await?;
    }

    state.camera_repo.delete(id).await?;
    state.cameras_changed();
    state.media_manager.withdraw_camera(id);
    // Its events went with the row, so their pictures go too.
    let dir = state.media_recording_dir.clone();
    let _ = tokio::task::spawn_blocking(move || vms_media::event_snapshot::remove_camera(&dir, id))
        .await;
    Ok(NoContent)
}

/// POST /cameras/{id}/recording/start
///
/// Starts recording, bringing the camera's live pipeline up first if it isn't
/// running. No separate "go live" call is needed.
#[endpoint]
pub async fn start_recording(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<serde_json::Value>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;

    let (camera, password) = state
        .camera_repo
        .get_decrypted(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("camera {id} not found")))?;

    if !camera.enabled {
        return Err(ApiError::bad_request("camera is disabled"));
    }

    let (rtsp_url, sub_rtsp_url) = resolve_camera_urls(&camera, password.as_deref());

    // Persist the intent before attempting to attach, whether or not that
    // succeeds, so boot recovery and reconnect handling can resume recording
    // later if the camera is unreachable right now.
    state.camera_repo.set_desired_recording(id, true).await?;

    state
        .media_manager
        .start_recording(id, &rtsp_url, sub_rtsp_url.as_deref())
        .await?;
    Ok(Json(serde_json::json!({"recording": true})))
}

/// POST /cameras/{id}/recording/stop
///
/// Detaches only the recording branch. The live pipeline and any active restream
/// or motion detection keep running. Use `DELETE /cameras/{id}` or stop the
/// restream separately to tear down live view.
#[endpoint]
pub async fn stop_recording(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;

    // This is the only place intent is cleared. Until it runs, boot recovery
    // and reconnect handling keep trying to resume recording.
    state.camera_repo.set_desired_recording(id, false).await?;

    state.media_manager.stop_recording(id).await?;
    Ok(NoContent)
}

/// Parse the optional `?quality=main|sub` query parameter.
fn parse_stream_quality(req: &mut Request) -> Result<Option<StreamQuality>, ApiError> {
    match req.query::<String>("quality").as_deref() {
        None => Ok(None),
        Some("main") => Ok(Some(StreamQuality::Main)),
        Some("sub") => Ok(Some(StreamQuality::Sub)),
        Some(other) => Err(ApiError::bad_request(format!(
            "invalid quality '{other}', expected 'main' or 'sub'"
        ))),
    }
}

/// The media-layer motion mode for a camera's stored setting.
pub fn media_motion_mode(mode: MotionDetectionMode) -> MotionMode {
    match mode {
        MotionDetectionMode::Keyframes => MotionMode::Keyframes,
        MotionDetectionMode::Full => MotionMode::Full,
    }
}

fn stored_motion_mode(mode: MotionMode) -> MotionDetectionMode {
    match mode {
        MotionMode::Keyframes => MotionDetectionMode::Keyframes,
        MotionMode::Full => MotionDetectionMode::Full,
    }
}

/// The stream quality live view uses for `camera`. A camera pinned to
/// `main` always gets main. Otherwise `requested` wins, defaulting to sub,
/// and sub falls back to main when the camera has no sub stream.
pub fn live_view_quality(
    camera: &camera::Model,
    requested: Option<StreamQuality>,
) -> StreamQuality {
    if camera.live_view_stream == LiveViewStream::Main {
        return StreamQuality::Main;
    }
    match requested.unwrap_or(StreamQuality::Sub) {
        StreamQuality::Sub if camera.sub_rtsp_url.is_none() => StreamQuality::Main,
        q => q,
    }
}

/// The reply of `POST /cameras/{id}/restream/start`.
#[derive(serde::Serialize, salvo::oapi::ToSchema)]
pub struct RestreamStartDto {
    /// The RTSP URL to play over TCP. It is served when this reply arrives;
    /// a DESCRIBE waits for the camera's answer. `null` when the backend
    /// can't tell its own address.
    pub restream_url: Option<String>,
    /// `rtsps` when the restream serves TLS, else `rtsp`.
    pub scheme: &'static str,
    /// SHA-256 of the RTSPS certificate to pin, uppercase hex pairs joined by
    /// `:`; `null` for plain RTSP.
    pub tls_fingerprint_sha256: Option<String>,
    /// `main` or `sub`, the stream actually served.
    pub quality: &'static str,
    /// The video codec, such as `H264` or `H265`: the stream's, or the one
    /// last seen on this camera while it connects; `null` if never seen.
    pub codec: Option<String>,
    /// Video flows now. `false` while the camera is connecting; DESCRIBE
    /// then answers once it does, and 404 if the camera refuses.
    pub live: bool,
}

/// POST /cameras/{id}/restream/start?quality=main|sub
///
/// Starts the RTSP restream for live view and serves `restream_url` before
/// replying, so a viewer can open it at once and catch the camera's first
/// keyframe. A camera known to be down answers an error instead. Defaults to
/// the sub stream, falling back to main (see [`live_view_quality`]). Does not
/// start recording. Viewers use RTSP over TCP; UDP SETUP gets 461.
#[endpoint(parameters(
    ("quality" = Option<String>, Query, description = "main or sub; the camera's live view stream when left out."),
))]
pub async fn start_restream(
    req: &mut Request,
    depot: &mut Depot,
) -> Result<Json<RestreamStartDto>, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let requested = parse_stream_quality(req)?;

    let (camera, password) = state
        .camera_repo
        .get_decrypted(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("camera {id} not found")))?;

    if !camera.enabled {
        return Err(ApiError::bad_request("camera is disabled"));
    }

    let quality = live_view_quality(&camera, requested);
    let (rtsp_url, sub_rtsp_url) = resolve_camera_urls(&camera, password.as_deref());

    let started = state
        .media_manager
        .start_restream(id, quality, &rtsp_url, sub_rtsp_url.as_deref())
        .await?;

    // The stored codec marks the cameras whose restream starts at boot.
    let stored = camera.codec.filter(|c| !c.is_empty());
    match started.codec.clone() {
        Some(codec) if stored.as_deref() != Some(codec.as_str()) => {
            if let Err(e) = state.camera_repo.set_codec(id, &codec).await {
                tracing::warn!(camera_id = %id, error = %e, "Failed to persist detected codec");
            }
        }
        Some(_) => {}
        None => {
            let (media, repo) = (state.media_manager.clone(), state.camera_repo.clone());
            let stored = stored.clone();
            tokio::spawn(async move {
                let wait = std::time::Duration::from_secs(15);
                if let Some(codec) = media.wait_for_codec(id, quality, wait).await {
                    if stored.as_deref() != Some(codec.as_str()) {
                        if let Err(e) = repo.set_codec(id, &codec).await {
                            tracing::warn!(camera_id = %id, error = %e, "Failed to persist detected codec");
                        }
                    }
                }
            });
        }
    }

    let restream_url = state.media_manager.restream_url(id, quality);
    let quality = match quality {
        StreamQuality::Main => "main",
        StreamQuality::Sub => "sub",
    };
    let tls = state.media_manager.restream_tls();
    Ok(Json(RestreamStartDto {
        restream_url,
        scheme: if tls.is_some() { "rtsps" } else { "rtsp" },
        tls_fingerprint_sha256: tls.map(|t| t.fingerprint_sha256.clone()),
        quality,
        codec: started.codec.or(stored),
        live: started.live,
    }))
}

/// POST /cameras/{id}/restream/stop?quality=main|sub
#[endpoint(parameters(
    ("quality" = Option<String>, Query, description = "main or sub."),
))]
pub async fn stop_restream(req: &mut Request, depot: &mut Depot) -> Result<NoContent, ApiError> {
    let state = depot.obtain::<AppState>().expect("AppState not in depot");
    let id = parse_id(req)?;
    let requested = parse_stream_quality(req)?;
    let camera = state
        .camera_repo
        .get(id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("camera {id} not found")))?;
    let quality = live_view_quality(&camera, requested);
    state.media_manager.stop_restream(id, quality).await;
    Ok(NoContent)
}

#[cfg(test)]
mod live_view_quality_tests {
    use super::*;

    fn camera(sub_rtsp_url: Option<&str>, live_view_stream: LiveViewStream) -> camera::Model {
        let now = chrono::Utc::now().fixed_offset();
        camera::Model {
            id: Uuid::new_v4(),
            name: "cam".into(),
            description: None,
            rtsp_url: "rtsp://cam/main".into(),
            sub_rtsp_url: sub_rtsp_url.map(Into::into),
            codec: None,
            manufacturer: None,
            model: None,
            username: None,
            password_enc: None,
            extra_config: serde_json::json!({}),
            ring_buffer_duration_secs: 30,
            ring_buffer_storage: RingBufferStorage::Memory,
            enabled: true,
            created_at: now,
            updated_at: now,
            retention_days: None,
            retention_disk_threshold_percent: None,
            desired_recording: false,
            timezone: None,
            motion_detection_enabled: false,
            thumbnails_enabled: false,
            live_view_stream,
            motion_detection_mode: MotionDetectionMode::Keyframes,
            groups: serde_json::json!([]),
            stream_facts: None,
        }
    }

    #[test]
    fn moving_to_a_new_host_needs_the_password_again() {
        let mut cam = camera(Some("rtsp://cam/sub"), LiveViewStream::Sub);
        let body =
            |v: serde_json::Value| -> UpdateCameraBody { serde_json::from_value(v).unwrap() };
        let moved = body(serde_json::json!({"rtsp_url": "rtsp://other.example/main"}));
        let same_host = body(serde_json::json!({"rtsp_url": "rtsp://cam:8554/other"}));
        let sub_moved = body(serde_json::json!({"sub_rtsp_url": "rtsp://10.9.9.9/sub"}));

        assert!(check_password_follows_host(&cam, &moved).is_ok());
        cam.password_enc = Some("enc:v2:k:x".into());
        assert!(check_password_follows_host(&cam, &moved).is_err());
        assert!(check_password_follows_host(&cam, &sub_moved).is_err());
        assert!(check_password_follows_host(&cam, &same_host).is_ok());
    }

    #[test]
    fn defaults_to_the_sub_stream() {
        let cam = camera(Some("rtsp://cam/sub"), LiveViewStream::Sub);
        assert_eq!(live_view_quality(&cam, None), StreamQuality::Sub);
    }

    #[test]
    fn falls_back_to_main_without_a_sub_stream() {
        let cam = camera(None, LiveViewStream::Sub);
        assert_eq!(live_view_quality(&cam, None), StreamQuality::Main);
        assert_eq!(
            live_view_quality(&cam, Some(StreamQuality::Sub)),
            StreamQuality::Main
        );
    }

    #[test]
    fn a_camera_pinned_to_main_always_gets_main() {
        let pinned = camera(Some("rtsp://cam/sub"), LiveViewStream::Main);
        assert_eq!(live_view_quality(&pinned, None), StreamQuality::Main);
        assert_eq!(
            live_view_quality(&pinned, Some(StreamQuality::Sub)),
            StreamQuality::Main
        );
    }

    #[test]
    fn an_explicit_main_request_is_honoured() {
        let cam = camera(Some("rtsp://cam/sub"), LiveViewStream::Sub);
        assert_eq!(
            live_view_quality(&cam, Some(StreamQuality::Main)),
            StreamQuality::Main
        );
    }
}
