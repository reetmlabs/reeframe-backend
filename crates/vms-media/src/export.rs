//! Recorded chunk files joined into one exported file, the first and last
//! trimmed where needed. This is the media side of `POST /recordings/export`.
//!
//! Samples are copied, so nothing is decoded and no quality is lost. A
//! trimmed piece starts on the keyframe at or before its start. All chunks
//! must share one codec and its parameter sets.

use std::path::{Path, PathBuf};
use std::time::Duration;

use reeflow::{Codec, ErrorKind, ExportPiece};
use vms_core::VmsError;

/// One recorded chunk contributing to an export.
///
/// `trim_start_ns`/`trim_stop_ns` are nanosecond offsets into this chunk's own
/// timeline, not the export range. Both `None` means the whole file is used.
/// They are only set on the first or last chunk of a range that does not line
/// up with the chunk's boundaries.
pub struct ExportChunk {
    pub file_path: String,
    pub trim_start_ns: Option<u64>,
    pub trim_stop_ns: Option<u64>,
}

/// Build `output_path` from `chunks`, in order. `codec` is the camera's codec
/// as stored on its recordings; only H.264 and H.265 are exported. A failed
/// export leaves no output. Blocking, so call it via `spawn_blocking`.
pub fn export_range(
    chunks: &[ExportChunk],
    codec: &str,
    output_path: &Path,
) -> Result<(), VmsError> {
    if !matches!(codec.to_ascii_uppercase().as_str(), "H264" | "H265") {
        return Err(VmsError::Media(format!(
            "export: unsupported codec '{codec}'"
        )));
    }
    let paths: Vec<PathBuf> = chunks.iter().map(|c| c.file_path.clone().into()).collect();
    let pieces: Vec<ExportPiece> = chunks
        .iter()
        .zip(&paths)
        .map(|(c, path)| ExportPiece {
            path,
            start: c.trim_start_ns.map(Duration::from_nanos),
            stop: c.trim_stop_ns.map(Duration::from_nanos),
        })
        .collect();
    reeflow::mp4_export(&pieces, output_path)
        .map(|_| ())
        .map_err(|e| {
            let piece = e.input.and_then(|i| chunks.get(i)).map(|c| &c.file_path);
            match (e.error.kind, piece) {
                (ErrorKind::Unsupported, Some(path)) => VmsError::Media(format!(
                    "export: {path}: other codec settings than the first chunk"
                )),
                (_, Some(path)) => VmsError::Media(format!("export: {path}: {}", e.error)),
                (ErrorKind::NotFound, None) => {
                    VmsError::Media("export: the range holds no frames".into())
                }
                (_, None) => {
                    VmsError::Media(format!("export: {}: {}", output_path.display(), e.error))
                }
            }
        })
}

/// The video track of an MP4 file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VideoInfo {
    /// `"h264"`, `"h265"` or `"av1"`.
    pub codec: &'static str,
    pub width: u32,
    pub height: u32,
    pub frames: usize,
}

/// The video track of the MP4 at `path`, when reeflow can read it.
pub fn video_info(path: &Path) -> Option<VideoInfo> {
    let info = reeflow::mp4_inspect(path).ok()?;
    let codec = match info.codec? {
        Codec::H264 => "h264",
        Codec::H265 => "h265",
        Codec::Av1 => "av1",
    };
    if info.width == 0 || info.height == 0 {
        return None;
    }
    Some(VideoInfo {
        codec,
        width: info.width,
        height: info.height,
        frames: usize::try_from(info.frames).unwrap_or(usize::MAX),
    })
}

/// True when `path` is an MP4 with an H.264, H.265 or AV1 video track that
/// reeflow can read.
pub fn has_video(path: &Path) -> bool {
    video_info(path).is_some_and(|v| v.frames > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> String {
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/h264_64x64_2s.mp4"
        )
        .into()
    }

    fn scratch() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("vms-media-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn chunk(start_ms: Option<u64>, stop_ms: Option<u64>) -> ExportChunk {
        ExportChunk {
            file_path: fixture(),
            trim_start_ns: start_ms.map(|ms| ms * 1_000_000),
            trim_stop_ns: stop_ms.map(|ms| ms * 1_000_000),
        }
    }

    #[test]
    fn chunks_join_with_the_ends_trimmed_on_keyframes() {
        let dir = scratch();
        let out = dir.join("out.mp4");
        // 20 frames at 10 fps with a keyframe every 5: the first piece starts
        // on the keyframe at 1.0 s and keeps 10 frames, the last keeps 5.
        export_range(
            &[
                chunk(Some(1200), None),
                chunk(None, None),
                chunk(None, Some(500)),
            ],
            "H264",
            &out,
        )
        .unwrap();
        let mp4 = reeflow::mp4_inspect(&out).unwrap();
        assert_eq!(mp4.frames, 10 + 20 + 5);
        assert!(mp4.starts_with_keyframe);
        // 35 frames at 10 fps, in reeflow's 90 kHz timescale.
        assert_eq!(mp4.timescale, 90_000);
        assert_eq!(mp4.fps, Some((90_000, 9000)));
        assert_eq!(mp4.duration, Duration::from_millis(3500));
        assert_eq!(
            video_info(&out),
            Some(VideoInfo {
                codec: "h264",
                width: 64,
                height: 64,
                frames: 35
            })
        );
        assert!(has_video(&out));
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn a_bad_chunk_fails_with_its_path_and_leaves_no_output() {
        let dir = scratch();
        let bad = dir.join("not_an_mp4.mp4");
        std::fs::write(&bad, b"definitely not an mp4").unwrap();
        let out = dir.join("out.mp4");
        let chunks = [
            chunk(None, None),
            ExportChunk {
                file_path: bad.to_string_lossy().into(),
                trim_start_ns: None,
                trim_stop_ns: None,
            },
        ];
        let err = export_range(&chunks, "H264", &out).unwrap_err();
        assert!(err.to_string().contains("not_an_mp4.mp4"), "{err}");
        assert!(!out.exists());
        assert!(!has_video(&bad));
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn other_codecs_are_refused() {
        let err = export_range(&[chunk(None, None)], "MJPEG", Path::new("/tmp/x.mp4")).unwrap_err();
        assert!(err.to_string().contains("unsupported codec"), "{err}");
    }
}
