//! Recording, the restream, motion detection and snapshots without Cisco's
//! OpenH264 (`REEFLOW_OPENH264` unset). This file is its own test process, so
//! that doesn't affect other tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use reeflow::{Stream, TapItem, TestCamera};
use uuid::Uuid;
use vms_core::RecordingChunkEvent;
use vms_media::{MediaConfig, MediaManager, StreamQuality};

/// Loops 320x240 H.264 at 10 fps, a moving ball with a keyframe per second,
/// over RTSP.
fn camera() -> TestCamera {
    let clip =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/h264_320x240_ball_4s.mp4");
    let engine = vms_media::reeflow_engine().unwrap();
    TestCamera::start(engine, &clip, "127.0.0.1:0").unwrap()
}

/// Bytes a restream viewer receives in `duration`.
async fn watch(url: &str, duration: Duration) -> u64 {
    let engine = vms_media::reeflow_engine().unwrap();
    let stream = Stream::open(engine, None, &[url]).unwrap();
    let bytes = Arc::new(AtomicU64::new(0));
    let counting = bytes.clone();
    let tap = stream
        .tap(0, move |item| {
            if let TapItem::Frame(f) = item {
                counting.fetch_add(f.data.len() as u64, Ordering::Relaxed);
            }
        })
        .unwrap();
    tokio::time::sleep(duration).await;
    drop(tap);
    bytes.load(Ordering::Relaxed)
}

#[tokio::test(flavor = "multi_thread")]
async fn recording_motion_and_snapshots_work_without_openh264() {
    std::env::remove_var("REEFLOW_OPENH264");
    let dir: PathBuf = std::env::temp_dir().join(format!("without-openh264-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let camera = camera();
    let url = camera.url().to_owned();

    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::unbounded_channel();
    let (live_tx, _live_rx) = tokio::sync::mpsc::unbounded_channel();
    let config = MediaConfig {
        recording_dir: dir.join("recordings"),
        rtsp_bind: "127.0.0.1:0".into(),
        rtsp_public_host: Some("127.0.0.1".into()),
        chunk_duration_secs: 2,
        ..Default::default()
    };
    let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
    let cam = Uuid::new_v4();

    media.start_recording(cam, &url, None).await.unwrap();
    media
        .start_restream(cam, StreamQuality::Main, &url, None, Some("H264"))
        .await
        .unwrap();
    media.require_motion(cam).await;

    let snapshot = media
        .capture_snapshot(cam, "jpeg", 80, &dir.join("snapshots"))
        .await
        .unwrap();
    assert!(std::fs::metadata(&snapshot).unwrap().len() > 0);

    assert!(media.restream_url(cam, StreamQuality::Main).is_some());

    let closed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match chunk_rx.recv().await {
                Some(RecordingChunkEvent::Closed { size_bytes, .. }) => return size_bytes,
                Some(_) => {}
                None => panic!("the chunk channel closed"),
            }
        }
    })
    .await
    .expect("no recording chunk was closed");
    assert!(closed > 0);

    let motion = tokio::time::timeout(Duration::from_secs(20), event_rx.recv()).await;
    assert!(
        matches!(motion, Ok(Some(_))),
        "no motion event from the moving ball"
    );

    media.shutdown().await.unwrap();
    std::fs::remove_dir_all(&dir).ok();
}

/// A viewer opened right after the restream starts gets data.
#[tokio::test(flavor = "multi_thread")]
async fn a_restream_viewer_gets_data() {
    let dir: PathBuf = std::env::temp_dir().join(format!("restream-viewer-{}", Uuid::new_v4()));
    let camera = camera();
    let url = camera.url().to_owned();
    let (event_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (chunk_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (live_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let config = MediaConfig {
        recording_dir: dir.join("recordings"),
        rtsp_bind: "127.0.0.1:0".into(),
        rtsp_public_host: Some("127.0.0.1".into()),
        ..Default::default()
    };
    let media = MediaManager::new(config, event_tx, chunk_tx, live_tx).unwrap();
    let cam = Uuid::new_v4();
    media
        .start_restream(cam, StreamQuality::Main, &url, None, Some("H264"))
        .await
        .unwrap();
    let restream_url = media.restream_url(cam, StreamQuality::Main).unwrap();
    let watched = watch(&restream_url, Duration::from_secs(3)).await;
    assert!(watched > 0, "the restream viewer got no data");
    media.shutdown().await.unwrap();
    std::fs::remove_dir_all(&dir).ok();
}
