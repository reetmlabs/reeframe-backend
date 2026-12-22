//! File encodes on reeflow: MP4 clips are decoded, scaled, given an
//! optional overlay, encoded to H.264 or AV1 and written as one MP4. Audio
//! is dropped.

use std::path::{Path, PathBuf};
use std::time::Duration;

use reeflow::{Anchor, Codec, Speed};
use vms_core::video_encoding::H264Complexity;
use vms_core::VmsError;

/// Threads one encode uses.
const THREADS: u32 = 2;
/// A keyframe at least this often.
const KEYFRAME_EVERY: Duration = Duration::from_secs(2);

fn speed(complexity: H264Complexity) -> Speed {
    match complexity {
        H264Complexity::Low => Speed::Fast,
        H264Complexity::Medium => Speed::Medium,
        H264Complexity::High => Speed::Slow,
    }
}

/// The codec to encode to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeCodec {
    H264,
    Av1,
}

/// An RGBA image drawn on every picture.
#[derive(Debug, Clone)]
pub struct OverlayImage {
    pub width: u32,
    pub height: u32,
    /// `width * height * 4` bytes.
    pub rgba: Vec<u8>,
    pub anchor: OverlayAnchor,
    /// 0.0 (invisible) to 1.0.
    pub opacity: f32,
}

/// Where an overlay sits on the picture, [`OVERLAY_MARGIN`] from the edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverlayAnchor {
    TopLeft,
    TopRight,
    BottomLeft,
    BottomRight,
    Center,
}

/// Pixels between an overlay and the picture's edges, as GStreamer's
/// textoverlay pads.
pub const OVERLAY_MARGIN: u32 = 25;

impl OverlayAnchor {
    fn raw(self) -> Anchor {
        match self {
            Self::TopLeft => Anchor::TopLeft,
            Self::TopRight => Anchor::TopRight,
            Self::BottomLeft => Anchor::BottomLeft,
            Self::BottomRight => Anchor::BottomRight,
            Self::Center => Anchor::Center,
        }
    }
}

/// What to encode the clips to.
#[derive(Debug, Clone)]
pub struct EncodeJob {
    pub codec: EncodeCodec,
    /// Picked from the output size when `None`.
    pub kbps: Option<u32>,
    /// Output size; the first clip's size when `None`.
    pub size: Option<(u32, u32)>,
    /// Encoder speed, from an x264-style preset.
    pub speed: H264Complexity,
    pub overlay: Option<OverlayImage>,
}

/// Where Cisco's OpenH264 library is, for H.264 encoding. Set once, before
/// the first encode; false when it was set already. Without it, the
/// `REEFLOW_OPENH264` environment variable names the file.
pub fn set_openh264_path(path: PathBuf) -> bool {
    reeflow::set_openh264_path(&path).is_ok()
}

/// True when H.264 can be encoded: on a GPU (VA-API or NVENC), or with
/// Cisco's OpenH264. OpenH264 is checked on each call, so a library
/// downloaded later is found.
pub fn h264_available() -> bool {
    reeflow::h264_encoder().is_ok()
}

/// The H.264 encoder an encode would use now: "h264_vaapi" or "h264_nvenc"
/// on a GPU, else "openh264"; `None` when there is none.
pub fn h264_encoder() -> Option<String> {
    reeflow::h264_encoder().ok()
}

/// Why H.264 can't be encoded, or `None` when it can.
pub fn h264_missing() -> Option<String> {
    reeflow::h264_encoder().err().map(|e| e.message)
}

/// True when reeflow decodes the clip at `path` (H.264 or H.265 MP4).
pub fn decodes(path: &Path) -> bool {
    reeflow::mp4_inspect(path).is_ok_and(|i| matches!(i.codec, Some(Codec::H264 | Codec::H265)))
}

/// Encodes `inputs`, one after the other, into `output`, replacing a file
/// already there.
pub fn encode_files(inputs: &[PathBuf], output: &Path, job: &EncodeJob) -> Result<(), VmsError> {
    let first = inputs
        .first()
        .ok_or_else(|| VmsError::Media("encode: no input clips".into()))?;
    let size = match job.size {
        Some(size) => size,
        None => {
            let info = reeflow::mp4_inspect(first)
                .map_err(|e| VmsError::Media(format!("{}: {e}", first.display())))?;
            (info.width, info.height)
        }
    };
    let kbps = job
        .kbps
        .unwrap_or_else(|| vms_core::video_encoding::default_h264_bitrate_kbps(size.0, size.1));
    let overlay = job.overlay.as_ref().map(|o| reeflow::Overlay {
        width: o.width,
        height: o.height,
        rgba: o.rgba.clone(),
        anchor: o.anchor.raw(),
        margin: OVERLAY_MARGIN,
        opacity: ((o.opacity.clamp(0.0, 1.0) * 100.0).round() as u32).max(1),
    });
    let job = reeflow::EncodeJob {
        codec: match job.codec {
            EncodeCodec::H264 => Codec::H264,
            EncodeCodec::Av1 => Codec::Av1,
        },
        kbps,
        size: job.size,
        speed: speed(job.speed),
        threads: THREADS,
        keyframe_every: KEYFRAME_EVERY,
        overlay,
    };
    // An earlier output of the same name is replaced, as GStreamer's filesink does.
    match std::fs::remove_file(output) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(VmsError::Media(format!(
                "encode: write {}: {e}",
                output.display()
            )))
        }
        _ => {}
    }
    reeflow::encode_files(inputs, output, &job)
        .map(|_| ())
        .map_err(|e| match e.input.and_then(|i| inputs.get(i)) {
            Some(input) => VmsError::Media(format!("{}: {}", input.display(), e.error)),
            None => VmsError::Media(format!("encode: {}", e.error)),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A copy of a 20-frame 64x64 H.264 MP4 in `dir`.
    fn clip(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        let fixture =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/h264_64x64_2s.mp4");
        std::fs::copy(fixture, &path).unwrap();
        path
    }

    fn job(codec: EncodeCodec, size: Option<(u32, u32)>) -> EncodeJob {
        EncodeJob {
            codec,
            kbps: Some(300),
            size,
            speed: H264Complexity::Low,
            overlay: None,
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("reeflow-encode-{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn two_clips_become_one_av1_mp4() {
        let dir = scratch("av1");
        let inputs = [clip(&dir, "a.mp4"), clip(&dir, "b.mp4")];
        let out = dir.join("out.mp4");
        std::fs::write(&out, b"an earlier output").unwrap();
        encode_files(&inputs, &out, &job(EncodeCodec::Av1, None)).unwrap();
        let mp4 = reeflow::mp4_inspect(&out).unwrap();
        assert_eq!(mp4.codec, Some(Codec::Av1), "{}", mp4.sample_entry);
        assert!(mp4.frames >= 8, "{} frames", mp4.frames);
        assert!(mp4.starts_with_keyframe);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_clip_becomes_scaled_h264_with_an_overlay() {
        if !h264_available() {
            eprintln!("skipped: no H.264 encoder");
            return;
        }
        let dir = scratch("h264");
        let input = clip(&dir, "a.mp4");
        let out = dir.join("out.mp4");
        let mut j = job(EncodeCodec::H264, Some((32, 32)));
        j.overlay = Some(OverlayImage {
            width: 8,
            height: 8,
            rgba: vec![255; 8 * 8 * 4],
            anchor: OverlayAnchor::BottomRight,
            opacity: 0.5,
        });
        encode_files(&[input], &out, &j).unwrap();
        let mp4 = reeflow::mp4_inspect(&out).unwrap();
        assert_eq!(mp4.codec, Some(Codec::H264), "{}", mp4.sample_entry);
        assert_eq!((mp4.width, mp4.height), (32, 32));
        assert!(mp4.frames >= 4);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn only_h264_and_h265_mp4_clips_are_decoded() {
        let dir = scratch("decodes");
        assert!(decodes(&clip(&dir, "a.mp4")));
        let text = dir.join("note.mp4");
        std::fs::write(&text, b"not a clip").unwrap();
        assert!(!decodes(&text));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_missing_clip_fails_with_its_path() {
        let err = encode_files(
            &[PathBuf::from("/nonexistent/clip.mp4")],
            Path::new("/nonexistent/out.mp4"),
            &job(EncodeCodec::Av1, None),
        )
        .unwrap_err();
        assert!(err.to_string().contains("/nonexistent/clip.mp4"), "{err}");
    }
}
