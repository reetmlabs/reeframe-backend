use std::path::Path;

use vms_core::{
    action::TranscodeConfig,
    node::{NodeInput, NodeOutput},
    pipeline::NodeId,
    video_encoding::{parse_resolution, H264Complexity, TranscodeCodec},
    VmsError,
};
use vms_media::reeflow_encode::{encode_files, EncodeCodec, EncodeJob};

use crate::dispatcher::ActionContext;

// -- Handler --

/// Re-encode the upstream artifact to H.264 or AV1 MP4 on a reeflow encode
/// session, scaled to `resolution` when set, or when an H.264 output would be
/// larger than the encoder accepts. Audio is dropped. H.264 and H.265 inputs
/// are decoded.
pub async fn execute(
    node_id: NodeId,
    cfg: &TranscodeConfig,
    input: &NodeInput,
    ctx: &ActionContext,
) -> NodeOutput {
    let Some(input_path) = input.first_artifact() else {
        return NodeOutput::failure(node_id, "transcode: no upstream artifact");
    };

    if let Err(e) = tokio::fs::create_dir_all(&ctx.recording_dir).await {
        return NodeOutput::failure(node_id, format!("transcode: create output dir: {e}"));
    }

    let stem = input_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("clip");
    let output_path = ctx
        .recording_dir
        .join(format!("{stem}_transcoded.{}", cfg.output_format));

    let cfg_clone = cfg.clone();
    let in_path = input_path.clone();
    let out_path = output_path.clone();

    let result =
        tokio::task::spawn_blocking(move || transcode_file(&in_path, &cfg_clone, &out_path))
            .await
            .map_err(|e| format!("transcode task panic: {e}"))
            .and_then(|r| r.map_err(|e| e.to_string()));

    match result {
        Ok(()) => {
            tracing::info!(node_id = %node_id, path = %output_path.display(), "Transcode: done");
            NodeOutput::success(node_id).with_artifact(output_path)
        }
        Err(e) => NodeOutput::failure(node_id, format!("transcode: {e}")),
    }
}

// -- Blocking implementation --

pub(crate) fn transcode_file(
    input: &Path,
    cfg: &TranscodeConfig,
    output: &Path,
) -> Result<(), VmsError> {
    let job = encode_job(cfg)?;
    encode_files(&[input.to_path_buf()], output, &job)
}

/// The encode job for `cfg`, after checking it.
fn encode_job(cfg: &TranscodeConfig) -> Result<EncodeJob, VmsError> {
    vms_core::video_encoding::check_transcode(cfg).map_err(VmsError::Media)?;
    let (codec, speed) = match TranscodeCodec::parse(&cfg.codec).map_err(VmsError::Media)? {
        TranscodeCodec::H264 => (
            EncodeCodec::H264,
            H264Complexity::from_preset(&cfg.preset).map_err(VmsError::Media)?,
        ),
        // The preset is ignored for AV1.
        TranscodeCodec::Av1 => (EncodeCodec::Av1, H264Complexity::Medium),
    };
    let size = cfg
        .resolution
        .as_deref()
        .map(parse_resolution)
        .transpose()
        .map_err(VmsError::Media)?;
    Ok(EncodeJob {
        codec,
        kbps: Some(cfg.bitrate_kbps),
        size,
        speed,
        overlay: None,
    })
}

// -- Tests --

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_clips::*;

    fn config(codec: &str, resolution: Option<&str>) -> TranscodeConfig {
        TranscodeConfig {
            codec: codec.into(),
            bitrate_kbps: 1000,
            resolution: resolution.map(Into::into),
            preset: "veryfast".into(),
            output_format: "mp4".into(),
        }
    }

    #[test]
    fn a_large_h265_source_is_transcoded_to_scaled_h264() {
        if !openh264() {
            return;
        }
        let out = output("h265_to_h264");
        transcode_file(&large_h265_clip(), &config("h264", None), &out).unwrap();
        assert_scaled_h264(&out);
        std::fs::remove_file(&out).ok();
    }

    #[test]
    fn an_explicit_resolution_is_used_and_av1_ignores_the_preset() {
        let out = output("resolution");
        let cfg = TranscodeConfig {
            preset: "turbo".into(),
            ..config("av1", Some("320x240"))
        };
        transcode_file(&large_h265_clip(), &cfg, &out).unwrap();
        let v = vms_media::video_info(&out).unwrap();
        assert_eq!((v.codec, v.width, v.height), ("av1", 320, 240));
        std::fs::remove_file(&out).ok();
    }

    #[test]
    fn unsupported_settings_fail_before_encoding() {
        for (cfg, expected) in [
            (config("h265", None), "H.265 output is not available"),
            (config("x264enc", None), "unknown codec 'x264enc'"),
            (config("h264", Some("8192x4320")), "too large for H.264"),
            (config("vp9", None), "VP9 output was removed"),
            (
                TranscodeConfig {
                    output_format: "mkv".into(),
                    ..config("h264", None)
                },
                "only mp4 output is available",
            ),
        ] {
            let out = output("refused");
            let err = transcode_file(&large_h265_clip(), &cfg, &out).unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
            assert!(!out.exists());
        }
    }
}
