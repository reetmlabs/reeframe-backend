//! `vms-media`: camera streams, recording, restream, live view and analytics
//! on the reeflow media engine.
//!
//! [`MediaManager`] opens a camera's main stream while something needs it
//! (recording, the main restream, a ring buffer, or a hold from
//! [`MediaManager::hold_live`]) and its sub stream for a sub restream or
//! analytics. Live view never implies recording, and stopping recording
//! never tears down live view.

pub mod branch_drop;
pub mod camera_status;
pub mod camera_tls;
pub mod engine;
pub mod event_snapshot;
pub mod export;
pub mod manager;
pub mod motion;
pub mod onvif;
pub mod recording_path;
pub mod reeflow_access;
pub(crate) mod reeflow_analytics;
pub mod reeflow_encode;
pub mod reeflow_live;
pub(crate) mod reeflow_media;
pub(crate) mod reeflow_recording;
pub mod reeflow_restream;
pub mod restream;
pub mod ring_buffer;

pub use camera_status::CameraStatus;
pub use engine::running as reeflow_engine;
pub use export::{export_range, has_video, video_info, ExportChunk, VideoInfo};
pub use manager::{MediaConfig, MediaManager, RestreamStart};
pub use motion::{MotionAnalyzer, MotionMode, MotionSignal};
pub use onvif::{discover, resolve_streams, DiscoveredDevice, ResolvedStreams};
pub use recording_path::resolve_recording_file;
pub use reeflow_access::{
    AnySession, ChunkCatalog, LiveHosts, SessionAccess, SessionOwner, SessionRoles, Viewer,
};
pub use reeflow_live::{CtlRequest, IceServer, LiveConfig, LiveSessions, Offered, Restarted};
pub use reeflow_media::{ProbeError, ProbeResult, StreamFactsEvent};
pub use reeflow_restream::{RestreamCredentials, RestreamTls};
pub use restream::StreamQuality;
pub use ring_buffer::{RingBuffer, RingBufferManager, TimestampedFrame};
