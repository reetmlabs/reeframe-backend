//! Async plugin traits for swappable backends: authentication, analytics,
//! audit logging and multi-node coordination.
//!
//! All traits are `async` (via [`async_trait`]) and `dyn`-safe so they can be
//! held behind `Arc<dyn Trait>` in the engine's service registry.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::error::VmsError;

// -- Auth provider --

/// Verifies API tokens and manages authenticated sessions.
///
/// The built-in implementations validate HS256 JWTs signed with a locally
/// configured secret, and JWTs issued by a Coordinator instance (verified
/// against its cached JWKS).
#[async_trait]
pub trait AuthProvider: Send + Sync {
    /// Verify `token` and return the claims it carries.
    ///
    /// # Errors
    ///
    /// Returns [`VmsError::Unauthorized`] if the token is missing, expired,
    /// or has an invalid signature.
    async fn verify_token(&self, token: &str) -> Result<AuthClaims, VmsError>;

    /// A short human-readable name for this provider (e.g. `"local-jwt"`).
    ///
    /// Used in logs and health-check responses to identify which backend is
    /// active.
    fn provider_name(&self) -> &'static str;
}

/// Claims extracted from a verified authentication token.
#[derive(Debug, Clone)]
pub struct AuthClaims {
    /// UUID of the authenticated user in the `users` table.
    pub user_id: Uuid,
    /// Login name of the authenticated user.
    pub username: String,
    /// Role strings granted to this user (e.g. `["admin", "viewer"]`).
    pub roles: Vec<String>,
    /// Unix timestamp (seconds since epoch) at which the token expires.
    pub expires_at: i64,
    /// The sign-in a local token belongs to; signing out ends just that one.
    /// `None` for API keys, Coordinator tokens and tokens from before 0.4.1.
    pub sign_in: Option<Uuid>,
    /// When the token was issued, in Unix seconds. `None` for API keys.
    pub issued_at: Option<i64>,
}

// -- Analytics provider --

/// Runs inference on camera frames and returns detections.
///
/// The workspace ships no implementation of this trait.
#[async_trait]
pub trait AnalyticsProvider: Send + Sync {
    /// Run inference on a raw `frame_data` byte slice from `camera_id`.
    ///
    /// `timestamp_ns` is the capture timestamp in nanoseconds since the Unix
    /// epoch, used to correlate detections with ring-buffer segments.
    ///
    /// # Errors
    ///
    /// Returns [`VmsError::Media`] if the frame cannot be decoded or
    /// [`VmsError::Config`] if the model is not loaded.
    async fn process_frame(
        &self,
        camera_id: Uuid,
        frame_data: &[u8],
        timestamp_ns: u64,
    ) -> Result<Vec<Detection>, VmsError>;

    /// A short human-readable name for this provider (e.g. `"object-detection"`).
    fn provider_name(&self) -> &'static str;

    /// The set of detection capabilities this provider supports.
    ///
    /// Called at startup so the engine can warn when a pipeline references a
    /// capability (e.g. [`AnalyticsCapability::FacialRecognition`]) that the
    /// active provider does not support.
    fn capabilities(&self) -> Vec<AnalyticsCapability>;
}

/// A single object detection returned by an [`AnalyticsProvider`].
#[derive(Debug, Clone)]
pub struct Detection {
    /// Class label, e.g. `"person"`, `"car"`, `"dog"`.
    pub label: String,
    /// Confidence score in the range `[0.0, 1.0]`.
    pub confidence: f32,
    /// Bounding box of the detected object in the frame.
    pub bbox: BoundingBox,
    /// Provider-specific metadata (e.g. face embedding vector, plate text).
    pub metadata: serde_json::Value,
}

/// Axis-aligned bounding box in normalised frame coordinates.
///
/// All values are in the range `[0.0, 1.0]` relative to the frame dimensions,
/// so the box is resolution-independent.
#[derive(Debug, Clone)]
pub struct BoundingBox {
    /// Normalised X coordinate of the top-left corner (`0.0` = left edge).
    pub x: f32,
    /// Normalised Y coordinate of the top-left corner (`0.0` = top edge).
    pub y: f32,
    /// Normalised width of the box.
    pub width: f32,
    /// Normalised height of the box.
    pub height: f32,
}

/// Detection capabilities that an [`AnalyticsProvider`] may advertise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnalyticsCapability {
    /// General-purpose object detection (person, vehicle, animal, etc.).
    ObjectDetection,
    /// Pixel-level motion detection between consecutive frames.
    MotionDetection,
    /// Detection of abrupt scene changes (camera tamper, cut, etc.).
    SceneChange,
    /// Identification of individuals by face.
    FacialRecognition,
    /// Reading of vehicle license plates.
    LicensePlateRecognition,
    /// Counting the number of people in a region.
    PeopleCounting,
    /// A provider-specific capability not covered by the standard variants.
    Custom(String),
}

// -- Audit sink --

/// Records security-relevant events for compliance and forensics.
///
/// [`LogAuditSink`] writes them to the log.
#[async_trait]
pub trait AuditSink: Send + Sync {
    /// Persist one audit entry.
    ///
    /// # Errors
    ///
    /// Returns [`VmsError::Database`] (or equivalent) if the entry cannot be
    /// written to the backing store.
    async fn record(&self, entry: AuditEntry) -> Result<(), VmsError>;

    /// A short human-readable name for this sink (e.g. `"tracing-audit"`).
    fn sink_name(&self) -> &'static str;
}

/// Writes each audit entry to the log, under the `audit` target.
pub struct LogAuditSink;

#[async_trait]
impl AuditSink for LogAuditSink {
    async fn record(&self, entry: AuditEntry) -> Result<(), VmsError> {
        tracing::info!(
            target: "audit",
            id = %entry.id,
            occurred_at = %entry.occurred_at,
            actor_id = ?entry.actor_id,
            actor_name = ?entry.actor_name,
            actor_role = ?entry.actor_role,
            client_addr = ?entry.client_addr,
            action = entry.action,
            resource_type = entry.resource_type,
            resource_id = ?entry.resource_id,
            outcome = ?entry.outcome,
            metadata = %entry.metadata,
        );
        Ok(())
    }

    fn sink_name(&self) -> &'static str {
        "log-audit"
    }
}

/// A single audit record describing one security-relevant action.
#[derive(Debug, Clone)]
pub struct AuditEntry {
    /// Unique identifier for this audit record.
    pub id: Uuid,
    /// Wall-clock time at which the event occurred.
    pub occurred_at: DateTime<Utc>,
    /// UUID of the user or service account that performed the action, if known.
    pub actor_id: Option<Uuid>,
    /// Display name of the actor (denormalised for read performance).
    pub actor_name: Option<String>,
    /// The actor's role at the time, such as `"operator"`.
    pub actor_role: Option<String>,
    /// The client's address, such as `"192.168.1.20"`.
    pub client_addr: Option<String>,
    /// Short verb describing what was done, e.g. `"pipeline.trigger"`.
    pub action: String,
    /// The kind of resource that was acted on, e.g. `"pipeline"`, `"camera"`.
    pub resource_type: String,
    /// The string-encoded ID of the resource that was acted on, if applicable.
    pub resource_id: Option<String>,
    /// The resource's name at the time, such as a camera's name. The
    /// database sink fills it in from the id when it is `None`.
    pub resource_name: Option<String>,
    /// Whether the action succeeded, failed, or was denied by policy.
    pub outcome: AuditOutcome,
    /// Additional context as a JSON object (request parameters, error details, etc.).
    pub metadata: serde_json::Value,
}

/// Outcome of an audited action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuditOutcome {
    /// The action completed successfully.
    Success,
    /// The action was attempted but failed due to an internal error.
    Failure,
    /// The action was rejected by an authorization policy before execution.
    Denied,
}

impl AuditOutcome {
    /// The name the activity log stores: `"success"`, `"failed"` or `"denied"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            AuditOutcome::Success => "success",
            AuditOutcome::Failure => "failed",
            AuditOutcome::Denied => "denied",
        }
    }

    /// The outcome named `name` (see [`Self::as_str`]).
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "success" => Some(AuditOutcome::Success),
            "failed" => Some(AuditOutcome::Failure),
            "denied" => Some(AuditOutcome::Denied),
            _ => None,
        }
    }
}

// -- Cluster coordinator --

/// Manages camera ownership and leadership across VMS nodes.
///
/// The workspace ships no implementation of this trait; a deployment is
/// currently a single host.
#[async_trait]
pub trait ClusterCoordinator: Send + Sync {
    /// Try to acquire exclusive ownership of a camera pipeline on this node.
    ///
    /// Returns `true` if the lease was granted (this node should process the
    /// camera), `false` if another node already holds the lease.
    ///
    /// # Errors
    ///
    /// Returns [`VmsError::Config`] if the coordinator is not reachable.
    async fn acquire_camera_lease(&self, camera_id: Uuid) -> Result<bool, VmsError>;

    /// Release the lease for `camera_id` so another node can acquire it.
    ///
    /// Should be called when the camera pipeline is shut down gracefully.
    ///
    /// # Errors
    ///
    /// Returns [`VmsError::Config`] if the coordinator is not reachable.
    async fn release_camera_lease(&self, camera_id: Uuid) -> Result<(), VmsError>;

    /// Returns `true` if this node is the current cluster leader.
    ///
    /// A single-host implementation should always return `true`.
    async fn is_leader(&self) -> bool;

    /// The stable identifier for this VMS node in the cluster.
    fn node_id(&self) -> Uuid;

    /// A short human-readable name for this coordinator (e.g. `"single-host-noop"`).
    fn coordinator_name(&self) -> &'static str;
}
