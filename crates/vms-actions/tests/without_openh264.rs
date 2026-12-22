//! Encoding actions without Cisco's OpenH264 configured, as on a system
//! where it was never downloaded. This file is its own test process, so
//! clearing the setting does not affect other tests.

use std::path::{Path, PathBuf};

use uuid::Uuid;
use vms_actions::{ActionContext, ActionDispatcher};
use vms_core::action::{
    ActionConfig, ClipOrder, GapFill, MergeClipsConfig, TranscodeConfig, WatermarkConfig,
    WatermarkPosition,
};
use vms_core::{NodeInput, NodeOutput, TriggerContext};

fn hide_openh264() {
    std::env::remove_var("REEFLOW_OPENH264");
}

fn clip() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/h265_4000x3000.mp4")
}

async fn run(config: ActionConfig, artifacts: usize, dir: &Path) -> NodeOutput {
    let node_id = Uuid::new_v4();
    let input = NodeInput {
        parent_outputs: (0..artifacts)
            .map(|_| NodeOutput::success(Uuid::new_v4()).with_artifact(clip()))
            .collect(),
        trigger_ctx: TriggerContext::for_schedule(Uuid::new_v4(), Uuid::new_v4()),
    };
    let ctx = ActionContext {
        recording_dir: dir.to_path_buf(),
        ..Default::default()
    };
    ActionDispatcher::dispatch(node_id, &config, &input, &ctx).await
}

fn transcode(codec: &str, output_format: &str) -> ActionConfig {
    ActionConfig::Transcode(TranscodeConfig {
        codec: codec.into(),
        bitrate_kbps: 500,
        resolution: Some("320x240".into()),
        preset: "fast".into(),
        output_format: output_format.into(),
    })
}

fn assert_needs_openh264(output: &NodeOutput) {
    assert!(!output.success);
    let error = output.error.as_deref().unwrap_or_default();
    assert!(error.contains("Cisco's OpenH264"), "{error}");
}

/// Asserts that the job wrote an MP4 in `codec`.
fn assert_codec(output: &NodeOutput, codec: &str) {
    assert!(output.success, "{:?}", output.error);
    let path = output.artifact_path.as_ref().expect("an artifact");
    assert_eq!(vms_media::video_info(path).map(|v| v.codec), Some(codec));
}

/// Without OpenH264, H.264 transcodes fail and the other jobs write AV1. A
/// GPU H.264 encoder takes OpenH264's place, and then every job writes H.264.
#[tokio::test]
async fn without_openh264_h264_transcodes_fail_and_the_other_jobs_write_av1() {
    hide_openh264();
    let dir = std::env::temp_dir().join(format!("without-openh264-{}", Uuid::new_v4()));
    let gpu = vms_media::reeflow_encode::h264_encoder();
    if let Some(encoder) = &gpu {
        eprintln!("H.264 is encoded with {encoder}");
        assert_ne!(encoder, "openh264");
    }
    let other = if gpu.is_some() { "h264" } else { "av1" };

    let h264 = run(transcode("h264", "mp4"), 1, &dir).await;
    if gpu.is_some() {
        assert_codec(&h264, "h264");
    } else {
        assert_needs_openh264(&h264);
    }
    let watermark = ActionConfig::Watermark(WatermarkConfig {
        text_template: "cam".into(),
        position: WatermarkPosition::TopLeft,
        font_size: 12,
        opacity: 1.0,
        bitrate_kbps: None,
    });
    assert_codec(&run(watermark, 1, &dir).await, other);
    let merge = ActionConfig::MergeClips(MergeClipsConfig {
        order: ClipOrder::Chronological,
        gap_fill: GapFill::Skip,
        output_format: "mp4".into(),
        bitrate_kbps: None,
    });
    assert_codec(&run(merge, 2, &dir).await, other);
    assert_codec(&run(transcode("av1", "mp4"), 1, &dir).await, "av1");

    std::fs::remove_dir_all(&dir).ok();
}
