//! Motion, thumbnails and snapshots for reeflow cameras, decoded by the
//! engine's feeds and snapshots.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use reeflow::{Feed, FeedConfig, ImageFormat, Picture, PixelFormat, Stream};
use tokio::sync::mpsc;
use uuid::Uuid;
use vms_core::event::Event;
use vms_core::VmsError;

use crate::motion::{MotionAnalyzer, MotionMode, MOTION_FRAME_HEIGHT, MOTION_FRAME_WIDTH};

/// A frame whose luma variance is below this is flat (levels²).
const BLANK_VARIANCE_THRESHOLD: f64 = 4.0;
/// Flat frames with mean luma at or below / at or above these are treated
/// as black / white. Covers both limited (16-235) and full range.
const BLANK_BLACK_MAX_MEAN: f64 = 32.0;
const BLANK_WHITE_MIN_MEAN: f64 = 224.0;

/// Pictures handed to the motion analyzer at most per second, as on GStreamer.
const MOTION_INTERVAL: Duration = Duration::from_millis(500);
/// JPEG quality of thumbnails, as on GStreamer.
const THUMBNAIL_QUALITY: u8 = 75;
/// Sample every Nth pixel on every Nth row for the blank check.
const BLANK_SAMPLE_STEP: usize = 4;

/// True for an all-black or all-white frame, which is what a camera with no
/// signal usually sends, so it does not replace a real thumbnail.
pub(crate) fn is_blank(luma: &[u8]) -> bool {
    let n = luma.len() as f64;
    if n == 0.0 {
        return true;
    }
    let mean = luma.iter().map(|&b| b as f64).sum::<f64>() / n;
    let variance = luma.iter().map(|&b| (b as f64 - mean).powi(2)).sum::<f64>() / n;
    variance < BLANK_VARIANCE_THRESHOLD
        && (mean <= BLANK_BLACK_MAX_MEAN || mean >= BLANK_WHITE_MIN_MEAN)
}

/// Decodes `stream` into small gray pictures and turns what the analyzer
/// finds into events, until the feed is dropped.
pub(crate) fn run_motion(
    stream: &Stream,
    camera_id: Uuid,
    mode: MotionMode,
    event_tx: mpsc::UnboundedSender<Event>,
) -> Result<Feed, reeflow::Error> {
    let config = FeedConfig {
        width: MOTION_FRAME_WIDTH,
        height: MOTION_FRAME_HEIGHT,
        format: PixelFormat::Gray8,
        keyframes_only: mode == MotionMode::Keyframes,
        interval: MOTION_INTERVAL,
        hardware: false,
    };
    let analyzer = Mutex::new(MotionAnalyzer::new(MOTION_FRAME_WIDTH, MOTION_FRAME_HEIGHT));
    stream.feed(config, move |picture| {
        let pts = Duration::from_micros(u64::try_from(picture.pts_us).unwrap_or(0));
        let signals = analyzer.lock().unwrap().process_frame(picture.data, pts);
        for signal in signals {
            let _ = event_tx.send(crate::motion::signal_to_event(camera_id, signal));
        }
    })
}

/// Writes one `{unix_ms}.jpg` at the stream's size into `dir/cam_{id}/` at
/// most once per `interval`, from keyframes only, until the feed is dropped.
/// Black or white pictures are skipped. Files are written on `rt`'s
/// blocking threads.
pub(crate) fn run_thumbnails(
    stream: &Stream,
    camera_id: Uuid,
    dir: PathBuf,
    interval: Duration,
    rt: tokio::runtime::Handle,
) -> Result<Feed, reeflow::Error> {
    let cam_dir = dir.join(format!("cam_{}", camera_id.as_simple()));
    if let Err(e) = std::fs::create_dir_all(&cam_dir) {
        tracing::warn!(camera_id = %camera_id, error = %e, "Cannot create the thumbnail folder");
    }
    let config = FeedConfig {
        format: PixelFormat::Rgb24,
        keyframes_only: true,
        interval,
        ..FeedConfig::default()
    };
    stream.feed(config, move |picture| {
        if is_blank_rgb(picture) {
            return;
        }
        let jpeg = match reeflow::encode_image(
            picture,
            ImageFormat::Jpeg {
                quality: THUMBNAIL_QUALITY,
            },
        ) {
            Ok(j) => j,
            Err(e) => {
                tracing::warn!(camera_id = %camera_id, error = %e, "Thumbnail encode failed");
                return;
            }
        };
        let path = cam_dir.join(format!("{}.jpg", chrono::Utc::now().timestamp_millis()));
        rt.spawn_blocking(move || {
            if let Err(e) = std::fs::write(&path, &jpeg) {
                tracing::warn!(camera_id = %camera_id, error = %e, "Thumbnail write failed");
            }
        });
    })
}

/// The stream's next keyframe at its own size, as PNG or JPEG bytes of
/// `quality` (1 to 100), within the engine's 5 s.
pub(crate) async fn snapshot(stream: &Stream, png: bool, quality: u8) -> Result<Vec<u8>, VmsError> {
    let format = if png {
        ImageFormat::Png
    } else {
        ImageFormat::Jpeg {
            quality: quality.clamp(1, 100),
        }
    };
    let fail = |why: String| VmsError::Media(format!("snapshot: {why}"));
    let pending = stream
        .snapshot(0, 0, format)
        .map_err(|e| fail(e.to_string()))?;
    match pending.await {
        Some(Ok(image)) => Ok(image),
        Some(Err(e)) if e.kind == reeflow::ErrorKind::NotFound => {
            Err(fail("no picture within 5 s".into()))
        }
        Some(Err(e)) => Err(fail(e.to_string())),
        None => Err(fail("the engine dropped the request".into())),
    }
}

/// True for an all-black or all-white RGB picture, judged on sampled luma.
fn is_blank_rgb(picture: &Picture<'_>) -> bool {
    let (w, h) = (picture.width as usize, picture.height as usize);
    let mut luma = Vec::with_capacity((w / BLANK_SAMPLE_STEP + 1) * (h / BLANK_SAMPLE_STEP + 1));
    for row in (0..h).step_by(BLANK_SAMPLE_STEP) {
        for col in (0..w).step_by(BLANK_SAMPLE_STEP) {
            let i = (row * w + col) * 3;
            let Some(px) = picture.data.get(i..i + 3) else {
                continue;
            };
            let y =
                (299 * u32::from(px[0]) + 587 * u32::from(px[1]) + 114 * u32::from(px[2])) / 1000;
            luma.push(y as u8);
        }
    }
    is_blank(&luma)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn picture(data: &[u8]) -> Picture<'_> {
        Picture {
            width: 16,
            height: 8,
            format: PixelFormat::Rgb24,
            data,
            pts_us: 0,
            source_width: 16,
            source_height: 8,
        }
    }

    #[test]
    fn black_and_white_pictures_are_blank_and_others_are_not() {
        for (value, blank) in [(0, true), (255, true), (128, false)] {
            let data = vec![value; 16 * 8 * 3];
            assert_eq!(is_blank_rgb(&picture(&data)), blank, "{value}");
        }
        let stripes: Vec<u8> = (0..16 * 8 * 3)
            .map(|i| if (i / 3) % 8 < 4 { 0 } else { 255 })
            .collect();
        assert!(!is_blank_rgb(&picture(&stripes)));
    }
}
