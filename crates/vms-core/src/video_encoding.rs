//! Rules for the video that the `transcode`, `watermark` and `merge_clips`
//! actions encode. They are checked when a pipeline is validated and again
//! when a job runs.

use crate::action::{MergeClipsConfig, TranscodeConfig};

/// Largest frame, in pixels, that the H.264 encoder (OpenH264) accepts, with
/// both sides rounded up to a multiple of 16. It is 4096x2304, the H.264 level
/// 5.2 limit.
pub const MAX_H264_FRAME_PIXELS: u64 = 9_437_184;

/// Whether the H.264 encoder accepts a `width`x`height` frame. It codes whole
/// 16x16 macroblocks, so the limit applies to the size rounded up to them.
pub fn fits_h264(width: u32, height: u32) -> bool {
    let blocks = |v: u32| u64::from(v).div_ceil(16) * 16;
    blocks(width) * blocks(height) <= MAX_H264_FRAME_PIXELS
}

/// Smallest `bitrate_kbps` a `watermark` or `merge_clips` job accepts.
pub const MIN_ENCODE_BITRATE_KBPS: u32 = 100;

/// Largest `bitrate_kbps` a `watermark` or `merge_clips` job accepts.
pub const MAX_ENCODE_BITRATE_KBPS: u32 = 100_000;

/// The H.264 bitrate, in kbps, used when a `watermark` or `merge_clips` job
/// sets none. It is 4000 kbps at 1920x1080 and 12000 kbps at 3840x2160,
/// following `pixels^log4(3)` through both points and kept within 300 to
/// 16000 kbps.
pub fn default_h264_bitrate_kbps(width: u32, height: u32) -> u32 {
    const FULL_HD_PIXELS: f64 = 1920.0 * 1080.0;
    let pixels = f64::from(width) * f64::from(height);
    let kbps = 4000.0 * (pixels / FULL_HD_PIXELS).powf(3f64.ln() / 4f64.ln());
    ((kbps / 100.0).round() as u32 * 100).clamp(300, 16_000)
}

/// Checks the optional `bitrate_kbps` of a `watermark` or `merge_clips` job.
pub fn check_encode_bitrate(bitrate_kbps: Option<u32>) -> Result<(), String> {
    match bitrate_kbps {
        Some(kbps) if !(MIN_ENCODE_BITRATE_KBPS..=MAX_ENCODE_BITRATE_KBPS).contains(&kbps) => {
            Err(format!(
                "bitrate_kbps {kbps} is out of range, expected \
                 {MIN_ENCODE_BITRATE_KBPS} to {MAX_ENCODE_BITRATE_KBPS}"
            ))
        }
        _ => Ok(()),
    }
}

/// Output codec of a `transcode` job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscodeCodec {
    H264,
    Av1,
}

impl TranscodeCodec {
    /// Parses a `transcode` codec setting. H.265, VP9 and any unknown value
    /// are rejected rather than replaced by another codec.
    pub fn parse(codec: &str) -> Result<Self, String> {
        match codec {
            "h264" => Ok(Self::H264),
            "av1" => Ok(Self::Av1),
            "h265" | "hevc" => Err(format!(
                "codec '{codec}' is not supported: H.265 output is not available, \
                 use h264 or av1"
            )),
            "vp9" => Err("codec 'vp9' is not supported: VP9 output was removed, \
                 use h264 or av1"
                .into()),
            other => Err(format!("unknown codec '{other}', expected h264 or av1")),
        }
    }
}

/// OpenH264 encoder complexity, from fastest to slowest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum H264Complexity {
    Low,
    Medium,
    High,
}

impl H264Complexity {
    /// Maps an x264-style speed preset to the nearest complexity. An empty
    /// preset means medium; an unknown one is rejected.
    pub fn from_preset(preset: &str) -> Result<Self, String> {
        match preset {
            "ultrafast" | "superfast" | "veryfast" => Ok(Self::Low),
            "" | "faster" | "fast" | "medium" => Ok(Self::Medium),
            "slow" | "slower" | "veryslow" | "placebo" => Ok(Self::High),
            other => Err(format!(
                "unknown preset '{other}', expected one of ultrafast, superfast, veryfast, \
                 faster, fast, medium, slow, slower, veryslow or placebo"
            )),
        }
    }

    /// Value of `openh264enc`'s `complexity` property.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }
}

/// Parses a `WxH` resolution such as `1920x1080`.
pub fn parse_resolution(res: &str) -> Result<(u32, u32), String> {
    let invalid = || format!("invalid resolution '{res}', expected WxH (e.g. 1920x1080)");
    let (w, h) = res.split_once('x').ok_or_else(invalid)?;
    let w: u32 = w.trim().parse().map_err(|_| invalid())?;
    let h: u32 = h.trim().parse().map_err(|_| invalid())?;
    if w == 0 || h == 0 {
        return Err(invalid());
    }
    Ok((w, h))
}

/// Checks the `output_format` of a `transcode` or `merge_clips` job: only
/// MP4 is written.
pub fn check_output_format(format: &str) -> Result<(), String> {
    match format {
        "mp4" => Ok(()),
        other => Err(format!(
            "output_format '{other}' is not supported: only mp4 output is available"
        )),
    }
}

/// Checks a `merge_clips` configuration: the output format and bitrate.
pub fn check_merge_clips(cfg: &MergeClipsConfig) -> Result<(), String> {
    check_output_format(&cfg.output_format)?;
    check_encode_bitrate(cfg.bitrate_kbps)
}

/// Checks a `transcode` configuration: the codec, the output format, for
/// H.264 the preset, and the resolution, which for H.264 must fit in
/// [`MAX_H264_FRAME_PIXELS`].
pub fn check_transcode(cfg: &TranscodeConfig) -> Result<(), String> {
    let codec = TranscodeCodec::parse(&cfg.codec)?;
    check_output_format(&cfg.output_format)?;
    if codec == TranscodeCodec::H264 {
        H264Complexity::from_preset(&cfg.preset)?;
    }
    if let Some(res) = &cfg.resolution {
        let (w, h) = parse_resolution(res)?;
        if codec == TranscodeCodec::H264 && !fits_h264(w, h) {
            return Err(format!(
                "resolution {w}x{h} is too large for H.264: at most \
                 {MAX_H264_FRAME_PIXELS} pixels (4096x2304) are supported, \
                 counted with both sides rounded up to a multiple of 16"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transcode(codec: &str, preset: &str, resolution: Option<&str>) -> TranscodeConfig {
        TranscodeConfig {
            codec: codec.into(),
            bitrate_kbps: 2000,
            resolution: resolution.map(Into::into),
            preset: preset.into(),
            output_format: "mp4".into(),
        }
    }

    #[test]
    fn h264_and_av1_are_accepted() {
        for codec in ["h264", "av1"] {
            assert_eq!(check_transcode(&transcode(codec, "fast", None)), Ok(()));
        }
    }

    #[test]
    fn h265_output_is_rejected() {
        for codec in ["h265", "hevc"] {
            let err = check_transcode(&transcode(codec, "fast", None)).unwrap_err();
            assert!(err.contains("H.265 output is not available"), "{err}");
        }
    }

    #[test]
    fn vp9_output_is_rejected() {
        let err = check_transcode(&transcode("vp9", "", None)).unwrap_err();
        assert!(err.contains("VP9 output was removed"), "{err}");
    }

    #[test]
    fn only_mp4_output_is_accepted() {
        for format in ["mkv", "webm", "avi", "ts", ""] {
            let cfg = TranscodeConfig {
                output_format: format.into(),
                ..transcode("h264", "fast", None)
            };
            let err = check_transcode(&cfg).unwrap_err();
            assert!(err.contains("only mp4 output is available"), "{err}");
            let merge = MergeClipsConfig {
                order: crate::action::ClipOrder::Chronological,
                gap_fill: crate::action::GapFill::Skip,
                output_format: format.into(),
                bitrate_kbps: None,
            };
            assert_eq!(check_merge_clips(&merge), Err(err));
        }
    }

    #[test]
    fn encoder_names_and_unknown_codecs_are_rejected() {
        for codec in ["x264enc", "x265enc", "mpeg2", ""] {
            let err = check_transcode(&transcode(codec, "fast", None)).unwrap_err();
            assert!(err.starts_with("unknown codec"), "{err}");
        }
    }

    #[test]
    fn presets_map_to_the_nearest_complexity() {
        let complexity = |p| H264Complexity::from_preset(p).unwrap();
        assert_eq!(complexity("ultrafast"), H264Complexity::Low);
        assert_eq!(complexity("veryfast"), H264Complexity::Low);
        assert_eq!(complexity(""), H264Complexity::Medium);
        assert_eq!(complexity("fast"), H264Complexity::Medium);
        assert_eq!(complexity("medium"), H264Complexity::Medium);
        assert_eq!(complexity("slow"), H264Complexity::High);
        assert_eq!(complexity("placebo"), H264Complexity::High);
    }

    #[test]
    fn an_unknown_h264_preset_is_rejected() {
        let err = check_transcode(&transcode("h264", "turbo", None)).unwrap_err();
        assert!(err.contains("unknown preset 'turbo'"), "{err}");
        assert_eq!(check_transcode(&transcode("av1", "turbo", None)), Ok(()));
    }

    #[test]
    fn an_h264_resolution_above_the_limit_is_rejected() {
        assert_eq!(
            check_transcode(&transcode("h264", "fast", Some("4096x2304"))),
            Ok(())
        );
        let err = check_transcode(&transcode("h264", "fast", Some("4000x3000"))).unwrap_err();
        assert!(err.contains("too large for H.264"), "{err}");
        assert_eq!(
            check_transcode(&transcode("av1", "", Some("4000x3000"))),
            Ok(())
        );
    }

    #[test]
    fn malformed_resolutions_are_rejected() {
        for res in ["bad", "1920", "0x1080", "1920x", "-1x2"] {
            assert!(parse_resolution(res).is_err(), "{res}");
        }
        assert_eq!(parse_resolution("1280 x 720"), Ok((1280, 720)));
    }

    #[test]
    fn the_limit_counts_whole_macroblocks() {
        assert!(fits_h264(4096, 2304));
        assert!(fits_h264(4090, 2300));
        // 9,435,000 pixels, but 3008x3152 once rounded up to macroblocks.
        assert!(!fits_h264(3000, 3145));
        let err = check_transcode(&transcode("h264", "", Some("3000x3145"))).unwrap_err();
        assert!(err.contains("too large for H.264"), "{err}");
    }

    #[test]
    fn the_default_bitrate_follows_the_frame_size() {
        assert_eq!(default_h264_bitrate_kbps(1920, 1080), 4000);
        assert_eq!(default_h264_bitrate_kbps(3840, 2160), 12_000);
        assert_eq!(default_h264_bitrate_kbps(1280, 720), 2100);
        assert_eq!(default_h264_bitrate_kbps(2560, 1440), 6300);
        assert_eq!(default_h264_bitrate_kbps(4096, 2304), 13_300);
        assert_eq!(default_h264_bitrate_kbps(160, 120), 300);
        assert_eq!(default_h264_bitrate_kbps(7680, 4320), 16_000);
    }

    #[test]
    fn an_encode_bitrate_out_of_range_is_rejected() {
        for kbps in [None, Some(100), Some(4000), Some(100_000)] {
            assert_eq!(check_encode_bitrate(kbps), Ok(()), "{kbps:?}");
        }
        for kbps in [0, 99, 100_001] {
            let err = check_encode_bitrate(Some(kbps)).unwrap_err();
            assert!(err.contains("out of range"), "{err}");
        }
    }
}
