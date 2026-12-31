use std::path::PathBuf;
use std::sync::Arc;

use sea_orm::DatabaseConnection;
use vms_core::VmsError;
use vms_db::{
    ApiKeyRepo, AuditRepo, CameraRepo, ContactListRepo, ContactRepo, DailyRecordingCoverageRepo,
    DestinationRepo, EventsRepo, ExportJobRepo, PipelineRepo, PipelineRunRepo, RecordingRepo,
    SettingsRepo, SourceRepo, TileLayoutRepo, UserRepo,
};
use vms_engine::{
    EventBus, Metrics, PipelineRegistry, ResourceManager, StatMonitor, TransportDispatcher,
    TriggerEvaluator,
};
use vms_media::{MediaManager, RingBufferManager};

use crate::auth::LocalJwtAuthProvider;
use crate::coordinator_auth::CoordinatorJwksAuthProvider;

/// Parses raw uploaded config-file bytes (`POST /system/config-file`) into
/// `(key, value)` pairs for the dynamic settings it holds, or an error
/// message if it has another key or doesn't deserialize onto `AppConfig`. Implemented in
/// `vms-daemon` (which owns `AppConfig`) and injected as a plain function
/// because `vms-daemon` already depends on `vms-api`, so the reverse
/// dependency is not possible.
pub type ConfigFileParser =
    dyn Fn(&[u8]) -> Result<Vec<(&'static str, serde_json::Value)>, String> + Send + Sync;

/// Checks and stores a new JWT secret for the next start, or says why not.
/// Implemented in `vms-daemon`, which owns the secret's file.
pub type SecretWriter = dyn Fn(&str) -> Result<(), String> + Send + Sync;

/// Shared application state injected into every Salvo handler via `affix-state`.
///
/// Constructed once in `main.rs` and cloned into the router. All inner types
/// are either `Clone` (repos hold an `Arc`-backed SeaORM pool) or wrapped in
/// `Arc` (MediaManager, EventBus, PipelineRegistry) so cloning is cheap.
#[derive(Clone)]
pub struct AppState {
    /// Raw connection, used only by the readiness probe (`GET /health/ready`) to
    /// check liveness and pending-migration status directly. Every other handler
    /// goes through a repo instead.
    pub db: DatabaseConnection,
    pub camera_repo: CameraRepo,
    pub source_repo: SourceRepo,
    pub dest_repo: DestinationRepo,
    pub contact_repo: ContactRepo,
    pub contact_list_repo: ContactListRepo,
    pub pipeline_repo: PipelineRepo,
    pub pipeline_run_repo: PipelineRunRepo,
    pub recording_repo: RecordingRepo,
    pub daily_coverage_repo: DailyRecordingCoverageRepo,
    pub export_job_repo: ExportJobRepo,
    pub settings_repo: SettingsRepo,
    pub tile_layout_repo: TileLayoutRepo,
    pub events_repo: EventsRepo,
    /// Resolved `media.recording_dir` as of this boot. Settings handlers need
    /// it for the disk-threshold check when rebuilding `RetentionConfig` after
    /// a hot retention update. The setting is cold (changing it needs a
    /// restart), so caching it once is correct for the process lifetime.
    pub media_recording_dir: PathBuf,
    pub config_parser: Arc<ConfigFileParser>,
    pub user_repo: UserRepo,
    /// The one-time token first-run setup needs; empty once an admin exists.
    pub setup_token: Arc<crate::setup_token::SetupToken>,
    /// Stores a JWT secret set through `PATCH /system/settings`. `None` when
    /// the config file or environment sets it, which would win.
    pub jwt_secret_writer: Option<Arc<SecretWriter>>,
    /// Failed sign-ins per user name and address, for the lockout.
    pub login_throttle: Arc<crate::login_throttle::LoginThrottle>,
    /// The activity log's storage, for `GET /audit/events`.
    pub audit_repo: AuditRepo,
    /// Where activity log entries go. The database sink on Community; the
    /// Pro build may put a tamper-proof one here.
    pub audit_sink: Arc<dyn vms_core::AuditSink>,
    /// The activity log features beyond the plain history: Community's
    /// `CommunityAudit` answers them with `pro_required`.
    pub audit_compliance: Arc<dyn vms_core::audit::AuditCompliance>,
    /// Custom roles: Community's `FixedRoles` answers changes with
    /// `pro_required`.
    pub custom_roles: Arc<dyn vms_core::rbac::CustomRoles>,
    /// Reverse proxies whose `Forwarded` and `X-Forwarded-For` headers name
    /// the client; empty unless `api.trusted_proxies` is set.
    pub trusted_proxies: Arc<vms_core::net::TrustedProxies>,
    /// Health is `degraded` below this percentage of free recording disk
    /// (`events.disk_low_percent`).
    pub disk_low_percent: f64,
    /// The edition and license; Community's `CommunityLicense` in this build.
    pub license: Arc<dyn vms_core::license::License>,
    pub api_key_repo: ApiKeyRepo,
    pub auth_provider: LocalJwtAuthProvider,
    /// `None` unless `[auth] mode = "oidc"`; set once at boot. `AuthMiddleware`
    /// accepts it as a second credential path in addition to `auth_provider`.
    pub coordinator_auth_provider: Option<Arc<CoordinatorJwksAuthProvider>>,
    pub media_manager: Arc<MediaManager>,
    /// The reeflow WebRTC server, for `/live/sessions`.
    pub live_sessions: Arc<vms_media::LiveSessions>,
    /// Who opened each `/live/sessions` session, which their requests are
    /// held to.
    pub session_roles: Arc<vms_media::SessionRoles>,
    /// The camera list on live sessions' `ctl` channel.
    pub ctl_cameras: Arc<crate::ctl_cameras::CtlCameras>,
    pub ring_buffer_manager: Arc<RingBufferManager>,
    pub event_bus: Arc<EventBus>,
    pub pipeline_registry: Arc<PipelineRegistry>,
    pub resource_manager: Arc<ResourceManager>,
    pub trigger_evaluator: Arc<TriggerEvaluator>,
    pub stat_monitor: Arc<StatMonitor>,
    pub metrics: Arc<Metrics>,
}

impl AppState {
    /// Reloads the pipeline registry and reconciles resource ref-counts against
    /// the change, in one call. Every handler that mutates a pipeline's nodes,
    /// edges, or triggers, a pipeline's own enabled state, or a source/destination
    /// a pipeline depends on, must call this after the mutation instead of
    /// touching `pipeline_registry`/`resource_manager` directly.
    pub async fn refresh_pipelines(&self) -> Result<(), VmsError> {
        let old = self.pipeline_registry.reload().await?;
        let new = self.pipeline_registry.snapshot();
        self.resource_manager.sync(&old, &new).await;
        Ok(())
    }

    /// Tells live sessions whose camera list changed, in the background.
    /// Call after cameras are added, removed or edited, or a user's access
    /// changes.
    pub fn cameras_changed(&self) {
        let ctl = self.ctl_cameras.clone();
        tokio::spawn(async move { ctl.changed().await });
    }

    /// Evict a destination's cached transport client. Call after a destination
    /// config update so the next delivery builds a fresh client instead of
    /// reusing one built from stale credentials.
    pub fn invalidate_transport(&self, dest_id: uuid::Uuid) {
        TransportDispatcher::invalidate(dest_id);
    }
}
