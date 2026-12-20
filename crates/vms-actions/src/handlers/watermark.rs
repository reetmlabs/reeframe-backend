use std::path::Path;

use minijinja::Environment;
use vms_core::{
    action::{WatermarkConfig, WatermarkPosition},
    node::{NodeInput, NodeOutput},
    pipeline::NodeId,
    VmsError,
};
use vms_media::reeflow_encode::{encode_files, EncodeJob, OverlayAnchor, OverlayImage};

use super::text_image;
use crate::dispatcher::ActionContext;

// -- Handler --

/// Burn a text watermark onto every frame of the upstream video artifact, on
/// a reeflow encode session: the text is drawn with the embedded DejaVu Sans
/// and blended in as an overlay, and the clip is encoded to MP4: H.264 when
/// Cisco's OpenH264 is there, else AV1. H.264 and H.265 inputs are decoded.
///
/// The text is a minijinja template rendered with `TriggerContext` variables.
/// Audio is dropped.
pub async fn execute(
    node_id: NodeId,
    cfg: &WatermarkConfig,
    input: &NodeInput,
    ctx: &ActionContext,
) -> NodeOutput {
    let Some(input_path) = input.first_artifact() else {
        return NodeOutput::failure(node_id, "watermark: no upstream artifact");
    };

    if let Err(e) = tokio::fs::create_dir_all(&ctx.recording_dir).await {
        return NodeOutput::failure(node_id, format!("watermark: create output dir: {e}"));
    }

    // -- Render template --
    let text = match render_text(&cfg.text_template, input) {
        Ok(t) => t,
        Err(e) => return NodeOutput::failure(node_id, format!("watermark template: {e}")),
    };

    let stem = input_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("clip");
    let output_path = ctx.recording_dir.join(format!("{stem}_watermarked.mp4"));

    let cfg_clone = cfg.clone();
    let in_path = input_path.clone();
    let out_path = output_path.clone();

    let result =
        tokio::task::spawn_blocking(move || watermark_file(&in_path, &text, &cfg_clone, &out_path))
            .await
            .map_err(|e| format!("watermark task panic: {e}"))
            .and_then(|r| r.map_err(|e| e.to_string()));

    match result {
        Ok(()) => {
            tracing::info!(node_id = %node_id, path = %output_path.display(), "Watermark: done");
            NodeOutput::success(node_id).with_artifact(output_path)
        }
        Err(e) => NodeOutput::failure(node_id, format!("watermark: {e}")),
    }
}

// -- Blocking implementation --

/// Burns `text` into `input`.
fn watermark_file(
    input: &Path,
    text: &str,
    cfg: &WatermarkConfig,
    output: &Path,
) -> Result<(), VmsError> {
    let overlay =
        text_image::render(text, text_image::points_to_px(cfg.font_size)).map(|img| OverlayImage {
            width: img.width,
            height: img.height,
            rgba: img.rgba,
            anchor: anchor(&cfg.position),
            opacity: cfg.opacity.clamp(0.0, 1.0),
        });
    let job = EncodeJob {
        codec: super::default_codec(),
        kbps: cfg.bitrate_kbps,
        size: None,
        speed: vms_core::video_encoding::H264Complexity::Medium,
        overlay,
    };
    encode_files(&[input.to_path_buf()], output, &job)
}

// -- Helpers --

fn render_text(template: &str, input: &NodeInput) -> Result<String, String> {
    let ctx = &input.trigger_ctx;
    let env = Environment::new();
    env.render_str(
        template,
        minijinja::context! {
            camera_id    => ctx.camera_id.map(|id| id.to_string()),
            source_id    => ctx.source_id.map(|id| id.to_string()),
            fired_at     => ctx.fired_at.to_rfc3339(),
            trigger_type => format!("{:?}", ctx.trigger_type),
            run_id       => ctx.run_id.map(|id| id.to_string()),
        },
    )
    .map_err(|e| e.to_string())
}

fn anchor(pos: &WatermarkPosition) -> OverlayAnchor {
    match pos {
        WatermarkPosition::TopLeft => OverlayAnchor::TopLeft,
        WatermarkPosition::TopRight => OverlayAnchor::TopRight,
        WatermarkPosition::BottomLeft => OverlayAnchor::BottomLeft,
        WatermarkPosition::BottomRight => OverlayAnchor::BottomRight,
        WatermarkPosition::Center => OverlayAnchor::Center,
    }
}

// -- Tests --

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::test_clips::*;

    fn config(position: WatermarkPosition) -> WatermarkConfig {
        WatermarkConfig {
            text_template: "cam".into(),
            position,
            font_size: 48,
            opacity: 0.8,
            bitrate_kbps: None,
        }
    }

    #[test]
    fn positions_map_to_their_anchor() {
        assert_eq!(anchor(&WatermarkPosition::TopLeft), OverlayAnchor::TopLeft);
        assert_eq!(anchor(&WatermarkPosition::Center), OverlayAnchor::Center);
        assert_eq!(
            anchor(&WatermarkPosition::BottomRight),
            OverlayAnchor::BottomRight
        );
    }

    #[test]
    fn a_large_h265_input_is_watermarked_as_scaled_h264() {
        if !openh264() {
            return;
        }
        let out = output("watermark_h265");
        let cfg = config(WatermarkPosition::BottomRight);
        watermark_file(&large_h265_clip(), "cam 1 | lobby", &cfg, &out).unwrap();
        assert_scaled_h264(&out);
        std::fs::remove_file(&out).ok();
    }

    #[test]
    fn an_av1_input_fails_with_a_clear_error() {
        let av1 = output("watermark_av1_in");
        let transcode = vms_core::action::TranscodeConfig {
            codec: "av1".into(),
            bitrate_kbps: 300,
            resolution: Some("64x64".into()),
            preset: String::new(),
            output_format: "mp4".into(),
        };
        crate::handlers::transcode::transcode_file(&large_h265_clip(), &transcode, &av1).unwrap();
        let out = output("watermark_av1_out");
        let err =
            watermark_file(&av1, "cam", &config(WatermarkPosition::TopLeft), &out).unwrap_err();
        assert!(err.to_string().contains("only H.264 and H.265"), "{err}");
        std::fs::remove_file(&av1).ok();
    }
}
