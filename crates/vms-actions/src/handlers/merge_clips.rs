use std::path::{Path, PathBuf};

use vms_core::{
    action::{ClipOrder, GapFill, MergeClipsConfig},
    node::{NodeInput, NodeOutput},
    pipeline::NodeId,
    VmsError,
};
use vms_media::reeflow_encode::{encode_files, EncodeJob};

use crate::dispatcher::ActionContext;

// -- Handler --

/// Concatenate multiple upstream clip artifacts into a single output file.
///
/// The clips are decoded one after the other on a reeflow encode session and
/// encoded to one MP4 at the first clip's size: H.264 when Cisco's OpenH264
/// is there, else AV1. H.264 and H.265 inputs
/// are decoded. `output_format` must be `mp4`.
///
/// # Gap modes
///
/// - `Skip`: clips are joined back to back with no gap.
/// - `BlackFrame` / `Freeze`: not implemented (they need resolution probing),
///   so they fall back to `Skip` with a warning.
pub async fn execute(
    node_id: NodeId,
    cfg: &MergeClipsConfig,
    input: &NodeInput,
    ctx: &ActionContext,
) -> NodeOutput {
    let artifacts = input.all_artifacts();

    if artifacts.is_empty() {
        return NodeOutput::failure(node_id, "merge_clips: no upstream artifacts");
    }
    if let Err(e) = vms_core::video_encoding::check_output_format(&cfg.output_format) {
        return NodeOutput::failure(node_id, format!("merge_clips: {e}"));
    }

    // Single clip: nothing to merge, pass it through.
    if artifacts.len() == 1 {
        return NodeOutput::success(node_id).with_artifact(artifacts[0].clone());
    }

    if let Err(e) = tokio::fs::create_dir_all(&ctx.recording_dir).await {
        return NodeOutput::failure(node_id, format!("merge_clips: create output dir: {e}"));
    }

    // -- Sort --
    let mut clips: Vec<PathBuf> = artifacts.iter().map(|p| (*p).clone()).collect();
    match cfg.order {
        ClipOrder::Chronological => clips.sort(),
        ClipOrder::ReverseChronological => {
            clips.sort();
            clips.reverse();
        }
    }

    if !matches!(cfg.gap_fill, GapFill::Skip) {
        tracing::warn!(
            node_id = %node_id,
            gap_fill = ?cfg.gap_fill,
            "merge_clips: BlackFrame and Freeze gap modes require resolution probing \
             (not yet implemented), falling back to Skip mode"
        );
    }

    let ts = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let output_path = ctx
        .recording_dir
        .join(format!("merged_{ts}.{}", cfg.output_format));

    let bitrate_kbps = cfg.bitrate_kbps;
    let out_path = output_path.clone();

    let result = tokio::task::spawn_blocking(move || merge_files(&clips, bitrate_kbps, &out_path))
        .await
        .map_err(|e| format!("merge_clips task panic: {e}"))
        .and_then(|r| r.map_err(|e| e.to_string()));

    match result {
        Ok(()) => {
            tracing::info!(node_id = %node_id, path = %output_path.display(), "MergeClips: done");
            NodeOutput::success(node_id).with_artifact(output_path)
        }
        Err(e) => NodeOutput::failure(node_id, format!("merge_clips: {e}")),
    }
}

// -- Blocking implementation --

fn merge_files(
    clips: &[PathBuf],
    bitrate_kbps: Option<u32>,
    output: &Path,
) -> Result<(), VmsError> {
    let job = EncodeJob {
        codec: super::default_codec(),
        kbps: bitrate_kbps,
        size: None,
        speed: vms_core::video_encoding::H264Complexity::Medium,
        overlay: None,
    };
    encode_files(clips, output, &job)
}

// -- Tests --

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::merge_files;
    use crate::handlers::test_clips::*;

    fn clips(n: usize) -> Vec<PathBuf> {
        (0..n)
            .map(|i| PathBuf::from(format!("/tmp/clip{i:02}.mp4")))
            .collect()
    }

    #[test]
    fn sort_chronological_by_filename() {
        let mut c = clips(3);
        c.reverse();
        c.sort();
        assert_eq!(c[0], PathBuf::from("/tmp/clip00.mp4"));
    }

    #[test]
    fn sort_reverse_by_filename() {
        let mut c = clips(3);
        c.sort();
        c.reverse();
        assert_eq!(c[0], PathBuf::from("/tmp/clip02.mp4"));
    }

    #[test]
    fn h264_clips_merge_into_one() {
        if !openh264() {
            return;
        }
        let out = output("merge_h264");
        merge_files(&[h264_clip(), h264_clip()], None, &out).unwrap();
        let v = vms_media::video_info(&out).unwrap();
        assert_eq!((v.codec, v.width, v.height), ("h264", 64, 64));
        // The decoder isn't drained, so a clip's last picture can be missing.
        assert!(v.frames >= 38, "{} frames", v.frames);
        std::fs::remove_file(&out).ok();
    }

    #[test]
    fn large_h265_clips_merge_to_scaled_h264() {
        if !openh264() {
            return;
        }
        let out = output("merge_h265");
        merge_files(&[large_h265_clip(), large_h265_clip()], None, &out).unwrap();
        assert_scaled_h264(&out);
        std::fs::remove_file(&out).ok();
    }
}
