//! Action and transport node configuration types.
//!
//! Every non-root, non-condition, non-fork node in a pipeline DAG is either an
//! *action node* or a *transport node*.
//!
//! - **Action nodes** transform media, control devices, or produce rendered
//!   text.  Their configuration is a concrete `*Config` struct wrapped in the
//!   [`ActionConfig`] discriminated enum.
//! - **Transport nodes** deliver artifacts or messages to an external
//!   destination.  They carry a [`TransportConfig`] for path/filename/body
//!   templates plus a `destination_id` foreign key.
//!
//! # Design: enum of named structs
//!
//! Each action type has its own dedicated config struct (e.g. [`TranscodeConfig`],
//! [`ExtractClipConfig`]).  [`ActionConfig`] is a tagged enum that wraps them.
//! This means:
//!
//! - Executor handlers receive the concrete struct, not the whole enum.
//! - API request bodies deserialize directly into the concrete struct.
//! - Each struct gets its own rustdoc page.
//!
//! Serde serializes the enum with an internal `action_type` tag, producing a
//! flat JSON object:
//!
//! ```json
//! { "action_type": "transcode", "codec": "h265", "bitrate_kbps": 4000 }
//! ```

use serde::{Deserialize, Serialize};
use uuid::Uuid;

// -- Supporting enums --

/// Order in which clips are sorted when merging.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ClipOrder {
    /// Oldest clip first.
    Chronological,
    /// Newest clip first.
    ReverseChronological,
}

/// Strategy for filling time gaps between concatenated clips.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum GapFill {
    /// Insert black frames for the duration of the gap.
    BlackFrame,
    /// Freeze the last frame of the preceding clip.
    Freeze,
    /// Skip the gap and join the clips directly.
    Skip,
}

/// Lossless compression algorithm used by the `compress` action.
///
/// Meant for non-video artifacts such as JSON detection logs, CSV exports,
/// and audit traces. Video is already entropy-coded by its codec, so these
/// algorithms do not shrink it; use `transcode` (H.265 / AV1) instead.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CompressionAlgorithm {
    /// Zstandard: best ratio/speed trade-off and the recommended default.
    Zstd,
    /// Gzip: widely compatible, slower than Zstd at equivalent ratios.
    Gzip,
    /// LZ4: fastest decompression, lower ratio than Zstd.
    Lz4,
}

/// Encryption algorithm used by the `encrypt` action.
///
/// Mostly used when footage must be stored in third-party storage (S3, SFTP,
/// etc.) that cannot be fully trusted, or for forensic evidence export where
/// only the recipient holds the decryption key.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum EncryptionAlgorithm {
    /// AES-256 in Galois/Counter Mode (authenticated encryption).
    Aes256Gcm,
}

/// Where the watermark text is rendered on the frame.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WatermarkPosition {
    /// Top-left corner.
    TopLeft,
    /// Top-right corner.
    TopRight,
    /// Bottom-left corner.
    BottomLeft,
    /// Bottom-right corner.
    BottomRight,
    /// Centred on the frame.
    Center,
}

/// Output format for the `render_notification` action.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum NotificationFormat {
    /// Plain text.
    Text,
    /// HTML, suitable for email transports.
    Html,
    /// Markdown, suitable for Slack / Matrix / Teams transports.
    Markdown,
}

// -- PTZ command --

/// A PTZ command for a camera, sent with `POST /cameras/{id}/ptz` or by the
/// `ptz_move` action, tagged by `mode`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PtzCommand {
    /// Move the camera to a preset position stored in the camera's firmware.
    ///
    /// The VMS sends only the preset slot number; the camera recalls its own
    /// saved pan/tilt/zoom coordinates.  Preset positions are configured
    /// directly on the camera, not stored in the VMS.
    Preset {
        /// Preset slot number, sent as the ONVIF preset token `"<n>"`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preset_id: Option<u32>,
        /// The camera's preset token from `GET /cameras/{id}/ptz/presets`;
        /// wins over `preset_id`. One of the two is required.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preset_token: Option<String>,
    },
    /// Pan, tilt and zoom at these speeds until `stop` or `timeout_ms`.
    Continuous {
        /// -1 (left) to 1 (right).
        pan: f32,
        /// -1 (down) to 1 (up).
        tilt: f32,
        /// -1 (out) to 1 (in).
        zoom: f32,
        /// Stop after this many milliseconds, 1 to 60000; without it the
        /// camera keeps moving until `stop` or its own limit.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u32>,
    },
    /// Stop panning, tilting and zooming.
    Stop,
    /// Move to an absolute pan/tilt/zoom position.
    Absolute {
        /// Absolute pan angle in degrees (camera-specific range).
        pan: f32,
        /// Absolute tilt angle in degrees (camera-specific range).
        tilt: f32,
        /// Absolute zoom level (camera-specific range).
        zoom: f32,
    },
    /// Move by a delta relative to the current position.
    Relative {
        /// Pan delta in degrees.
        pan: f32,
        /// Tilt delta in degrees.
        tilt: f32,
        /// Zoom delta.
        zoom: f32,
    },
}

// -- Per-action configuration structs --

/// Configuration for the `transcode` action.
///
/// Re-encodes the upstream artifact to a different codec, bitrate, or
/// resolution on the reeflow engine. Use this action, rather than `compress`, to
/// reduce video file size. [`crate::video_encoding::check_transcode`] checks it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct TranscodeConfig {
    /// Target codec: `"h264"` or `"av1"`.
    pub codec: String,
    /// Target bitrate in kilobits per second.
    pub bitrate_kbps: u32,
    /// Optional resolution override (e.g. `"1920x1080"`); `None` keeps the source resolution.
    pub resolution: Option<String>,
    /// x264-style speed preset (e.g. `"fast"`, `"slow"`), mapped to the
    /// nearest OpenH264 complexity for H.264 and ignored for other codecs.
    pub preset: String,
    /// Container format for the output file; only `"mp4"` is accepted.
    pub output_format: String,
}

/// Extra seconds `extract_clip` searches before `pre_event_secs` to find a
/// keyframe to start the clip on. Shared with the code that sizes a
/// camera's ring buffer, so both agree on the true required span.
pub const EXTRACT_CLIP_KEYFRAME_SEARCH_SECS: u32 = 5;

/// Upper bound on a camera's derived ring buffer size, regardless of how
/// large any `extract_clip` node's `pre_event_secs + post_event_secs` is, so
/// one misconfigured node cannot blow up per-camera memory use.
pub const MAX_RING_BUFFER_SECS: u32 = 120;

/// Extra ring buffer capacity beyond the bare minimum window, absorbing the
/// jitter between when `event_pts` is captured and when `extract_clip`
/// reads the buffer, so eviction does not race the read.
pub const RING_BUFFER_EVICTION_SAFETY_SECS: u32 = 5;

/// Configuration for the `extract_clip` action.
///
/// Cuts a time-bounded segment from the camera's ring-buffer centred on the
/// event timestamp.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct ExtractClipConfig {
    /// Seconds of footage to include *before* the event timestamp.
    pub pre_event_secs: u32,
    /// Seconds of footage to include *after* the event timestamp.
    pub post_event_secs: u32,
    /// Container format for the extracted clip (e.g. `"mp4"`).
    pub format: String,
    /// Camera to extract from.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
}

/// Configuration for the `snapshot` action.
///
/// Captures a single still frame from a camera.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct SnapshotConfig {
    /// Image format (e.g. `"jpeg"`, `"png"`).
    pub format: String,
    /// JPEG quality 1-100 (ignored for lossless formats such as PNG).
    pub quality: u8,
    /// Camera to snapshot.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
}

/// Configuration for the `merge_clips` action.
///
/// Concatenates multiple clip artifacts from parent nodes into a single file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct MergeClipsConfig {
    /// Sort order applied to the input clips before concatenation.
    pub order: ClipOrder,
    /// How to handle time gaps between clips.
    pub gap_fill: GapFill,
    /// Container format for the merged output; only `"mp4"` is accepted.
    pub output_format: String,
    /// H.264 bitrate in kbps. `None` picks one from the output frame size, see
    /// [`default_h264_bitrate_kbps`](crate::video_encoding::default_h264_bitrate_kbps).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bitrate_kbps: Option<u32>,
}

/// Configuration for the `compress` action.
///
/// Applies lossless compression to the upstream artifact.  Only useful for
/// non-video artifacts (JSON, CSV, logs).  See [`CompressionAlgorithm`] for
/// why this action should not be applied to video files.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct CompressConfig {
    /// Compression algorithm to apply.
    pub algorithm: CompressionAlgorithm,
    /// Compression level (algorithm-specific, e.g. 1-22 for Zstd).
    pub level: u8,
}

/// Configuration for the `encrypt` action.
///
/// Encrypts the upstream artifact using authenticated encryption.  The output
/// file can only be decrypted by a party that has access to the named key.
///
/// # Example pipeline
///
/// ```text
/// ExtractClip -> Watermark -> Encrypt -> Transport(S3)
/// ```
///
/// The clip lands on S3 already encrypted, so a bucket breach does not expose
/// footage without the key.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct EncryptConfig {
    /// Encryption algorithm to use.
    pub algorithm: EncryptionAlgorithm,
    /// Logical name of the encryption key.
    ///
    /// Key material is never stored in the pipeline config. `"default"` uses
    /// the daemon's configured encryption key; any other name is read at
    /// run-time from a base64 key file under `/etc/reeframe/keys/`.
    pub key_ref: String,
}

/// Refuses a `key_ref` that isn't a plain name: letters, digits, `_` and
/// `-`, at most 64, since it becomes a file name.
pub fn check_key_ref(key_ref: &str) -> Result<(), String> {
    let plain = !key_ref.is_empty()
        && key_ref.len() <= 64
        && key_ref
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if plain {
        Ok(())
    } else {
        Err(format!(
            "key_ref {key_ref:?} may only use letters, digits, _ and -, at most 64"
        ))
    }
}

/// Configuration for the `watermark` action.
///
/// Burns a text watermark onto every frame of a video or onto an image.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct WatermarkConfig {
    /// minijinja template evaluated at run-time with [`TriggerContext`] in scope.
    ///
    /// Example: `"{{ camera_name }} | {{ fired_at }}"`.
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub text_template: String,
    /// Where on the frame to render the watermark.
    pub position: WatermarkPosition,
    /// Font size in points.
    pub font_size: u32,
    /// Watermark opacity: `0.0` = fully transparent, `1.0` = fully opaque.
    pub opacity: f32,
    /// H.264 bitrate in kbps. `None` picks one from the output frame size, see
    /// [`default_h264_bitrate_kbps`](crate::video_encoding::default_h264_bitrate_kbps).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bitrate_kbps: Option<u32>,
}

/// Configuration for the `render_notification` action.
///
/// Renders a minijinja template into a [`NodeOutput::text`] string that
/// downstream transport nodes use as the message body.
///
/// [`NodeOutput::text`]: crate::node::NodeOutput::text
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct RenderNotificationConfig {
    /// minijinja template rendered with [`TriggerContext`] variables in scope.
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub template: String,
    /// Format of the rendered output, which determines which transport types
    /// can consume it directly.
    pub format: NotificationFormat,
}

/// Configuration for the `delay` action.
///
/// Pauses the pipeline branch for a fixed duration.  Useful for rate-limiting
/// or implementing a "wait N seconds before sending" pattern.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct DelayConfig {
    /// Number of seconds to sleep before the next node executes.
    pub duration_secs: u64,
}

/// Configuration for the `ptz_move` action.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct PtzMoveConfig {
    /// Target camera.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
    /// The movement to perform.
    pub command: PtzCommand,
}

/// Configuration for the `start_recording` action.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct StartRecordingConfig {
    /// Target camera.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
    /// Maximum recording duration in seconds.  `0` means record indefinitely
    /// until a `stop_recording` action fires.
    pub duration_secs: u32,
    /// Quality profile name (camera-specific, e.g. `"high"`, `"low"`).
    pub quality: String,
}

/// Configuration for the `stop_recording` action.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct StopRecordingConfig {
    /// Target camera.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
}

/// Configuration for the `set_stream_quality` action.
///
/// Switches a camera to a different streaming quality profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct SetStreamQualityConfig {
    /// Target camera.  `None` inherits `camera_id` from the [`TriggerContext`].
    ///
    /// [`TriggerContext`]: crate::trigger::TriggerContext
    pub camera_id: Option<Uuid>,
    /// Quality profile name to activate (camera-specific, e.g. `"main"`, `"sub"`).
    pub profile: String,
}

/// Configuration for the `trigger_alarm_output` action.
///
/// Pulses an alarm output relay on a camera or NVR for a fixed duration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct TriggerAlarmOutputConfig {
    /// Identifier of the alarm output channel on the camera or NVR.
    pub output_id: String,
    /// How many seconds to hold the relay closed.
    pub duration_secs: u32,
}

// -- ActionConfig enum --

/// Discriminated union of all action node configurations.
///
/// Stored as JSONB/JSON in `pipeline_nodes.config` with `action_type` as the
/// internal serde tag.  The Action Executor matches on this enum to dispatch to
/// the correct handler and destructures the inner struct to obtain typed
/// parameters:
///
/// ```rust,ignore
/// match &node.action_config {
///     Some(ActionConfig::Transcode(cfg))   => transcode_handler(input, cfg).await,
///     Some(ActionConfig::ExtractClip(cfg)) => extract_clip_handler(input, cfg).await,
///     // …
/// }
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
#[serde(tag = "action_type", rename_all = "snake_case")]
pub enum ActionConfig {
    /// Re-encode media to a different codec / bitrate / resolution.
    Transcode(TranscodeConfig),
    /// Extract a time-bounded clip from the ring-buffer.
    ExtractClip(ExtractClipConfig),
    /// Capture a single still frame.
    Snapshot(SnapshotConfig),
    /// Concatenate multiple clips into one file.
    MergeClips(MergeClipsConfig),
    /// Losslessly compress a non-video artifact.
    Compress(CompressConfig),
    /// Encrypt an artifact using AES-256-GCM.
    Encrypt(EncryptConfig),
    /// Burn a text watermark onto a video or image.
    Watermark(WatermarkConfig),
    /// Render a minijinja template to a notification text string.
    RenderNotification(RenderNotificationConfig),
    /// Pause pipeline execution for a fixed duration.
    Delay(DelayConfig),
    /// Send a PTZ move command to a camera.
    PtzMove(PtzMoveConfig),
    /// Start a recording session on a camera.
    StartRecording(StartRecordingConfig),
    /// Stop the active recording session on a camera.
    StopRecording(StopRecordingConfig),
    /// Switch a camera to a different streaming quality profile.
    SetStreamQuality(SetStreamQualityConfig),
    /// Pulse an alarm output relay on a camera or NVR.
    TriggerAlarmOutput(TriggerAlarmOutputConfig),
    /// No-op: does nothing and always succeeds. Useful as a condition
    /// branch's terminus when no real action is needed.
    Skip,
}

impl ActionConfig {
    /// Returns the `snake_case` type name of this action.
    ///
    /// Useful for logging, metrics, and API responses where only the
    /// discriminator string is needed without re-serializing the full config.
    pub fn action_type_str(&self) -> &'static str {
        match self {
            Self::Transcode(_) => "transcode",
            Self::ExtractClip(_) => "extract_clip",
            Self::Snapshot(_) => "snapshot",
            Self::MergeClips(_) => "merge_clips",
            Self::Compress(_) => "compress",
            Self::Encrypt(_) => "encrypt",
            Self::Watermark(_) => "watermark",
            Self::RenderNotification(_) => "render_notification",
            Self::Delay(_) => "delay",
            Self::PtzMove(_) => "ptz_move",
            Self::StartRecording(_) => "start_recording",
            Self::StopRecording(_) => "stop_recording",
            Self::SetStreamQuality(_) => "set_stream_quality",
            Self::TriggerAlarmOutput(_) => "trigger_alarm_output",
            Self::Skip => "skip",
        }
    }
}

// -- Transport node config --

/// Optional template overrides for a transport node.
///
/// Stored in `pipeline_nodes.config` alongside the `destination_id` foreign
/// key.  All fields are minijinja templates evaluated with [`TriggerContext`]
/// variables in scope.  When a field is `None`, the transport adapter falls
/// back to its destination-level defaults.
///
/// [`TriggerContext`]: crate::trigger::TriggerContext
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "oapi", derive(salvo_oapi::ToSchema))]
pub struct TransportConfig {
    /// minijinja template for the remote directory path.
    ///
    /// Example: `"recordings/{{ camera_name }}/{{ fired_at | date }}"`.
    pub path_template: Option<String>,
    /// minijinja template for the remote filename.
    ///
    /// Example: `"{{ fired_at | timestamp }}_{{ camera_name }}.mp4"`.
    pub filename_template: Option<String>,
    /// minijinja template for the message body.
    ///
    /// When `None` and the upstream node produced a [`NodeOutput::text`] (e.g.
    /// via `render_notification`), that text is used verbatim.
    ///
    /// [`NodeOutput::text`]: crate::node::NodeOutput::text
    pub message_template: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_clip_config_with_use_manual_range_still_loads() {
        let stored = serde_json::json!({
            "action_type": "extract_clip",
            "pre_event_secs": 20,
            "post_event_secs": 30,
            "format": "mp4",
            "camera_id": null,
            "use_manual_range": true,
        });
        let ActionConfig::ExtractClip(cfg) = serde_json::from_value(stored).unwrap() else {
            panic!("expected an extract_clip config");
        };
        assert_eq!(cfg.pre_event_secs, 20);
        assert_eq!(cfg.post_event_secs, 30);
    }

    #[test]
    fn watermark_and_merge_configs_without_a_bitrate_still_load() {
        let stored = serde_json::json!({
            "action_type": "watermark",
            "text_template": "cam",
            "position": "top_left",
            "font_size": 12,
            "opacity": 1.0,
        });
        let ActionConfig::Watermark(cfg) = serde_json::from_value(stored).unwrap() else {
            panic!("expected a watermark config");
        };
        assert_eq!(cfg.bitrate_kbps, None);

        let stored = serde_json::json!({
            "action_type": "merge_clips",
            "order": "chronological",
            "gap_fill": "skip",
            "output_format": "mp4",
            "bitrate_kbps": 8000,
        });
        let ActionConfig::MergeClips(cfg) = serde_json::from_value(stored).unwrap() else {
            panic!("expected a merge_clips config");
        };
        assert_eq!(cfg.bitrate_kbps, Some(8000));
    }
}
