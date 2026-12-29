//! `vms-core`: shared domain types, error definitions, and the pipeline DAG model.
//!
//! Every other crate in the workspace depends on this one, and it depends on
//! no other workspace crate. Public types that cross crate boundaries live here.
//!
//! # Module overview
//!
//! | Module | Purpose |
//! |--------|---------|
//! | [`error`] | [`VmsError`], the error type shared by all crates |
//! | [`event`] | [`Event`] and [`TopicKey`], the Event Bus message format |
//! | [`resource`] | Lifecycle tracking types for the Resource Manager |
//! | [`trigger`] | Trigger configuration and the [`TriggerContext`] injected at run-time |
//! | [`action`] | Action and transport node configuration enums |
//! | [`pipeline`] | [`PipelineDag`]: compile, validate, and walk the pipeline graph |
//! | [`node`] | [`NodeInput`] / [`NodeOutput`]: data passed between nodes at execution time |
//! | [`plugin`] | Async plugin traits (`AuthProvider`, `AnalyticsProvider`, `AuditSink`, `ClusterCoordinator`) |
//! | [`source`] | [`SourceType`]: discriminator for external source adapters |
//! | [`video_encoding`] | Codec, preset and frame size rules for encoding actions |

pub mod action;
pub mod audit;
pub mod error;
pub mod event;
pub mod license;
pub mod net;
pub mod node;
pub mod outbound;
pub mod pipeline;
pub mod plugin;
pub mod pro;
pub mod rbac;
pub mod recording_event;
pub mod resource;
pub mod rtsp_url;
pub mod settings;
pub mod source;
pub mod system_event;
pub mod trigger;
pub mod video_encoding;

// -- Flat re-exports for ergonomic use in other crates --

pub use error::VmsError;

pub use event::{Event, TopicKey};

pub use recording_event::RecordingChunkEvent;

pub use settings::{setting_meta, SettingMeta, KNOWN_SETTINGS, STARTUP_ONLY_SETTINGS};

pub use resource::{ResourceEntry, ResourceId, ResourceState, RingBufferMode};

pub use trigger::{
    CompareOperator, ScheduleMode, StatMetric, SystemSignal, TriggerConfig, TriggerContext,
    TriggerType,
};

pub use action::{
    ActionConfig, ClipOrder, CompressConfig, CompressionAlgorithm, DelayConfig, EncryptConfig,
    EncryptionAlgorithm, ExtractClipConfig, GapFill, MergeClipsConfig, NotificationFormat,
    PtzCommand, PtzMoveConfig, RenderNotificationConfig, SetStreamQualityConfig, SnapshotConfig,
    StartRecordingConfig, StopRecordingConfig, TranscodeConfig, TransportConfig,
    TriggerAlarmOutputConfig, WatermarkConfig, WatermarkPosition,
};

pub use pipeline::{
    CompiledPipeline, EdgeType, NodeId, NodeType, PipelineCameraRef, PipelineDag, PipelineEdge,
    PipelineNode, PipelineTrigger,
};

pub use node::{NodeInput, NodeOutput, TransferProgress};

pub use plugin::{
    AnalyticsCapability, AnalyticsProvider, AuditEntry, AuditOutcome, AuditSink, AuthClaims,
    AuthProvider, BoundingBox, ClusterCoordinator, Detection, LogAuditSink,
};

pub use source::SourceType;
