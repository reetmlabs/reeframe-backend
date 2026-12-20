//! Input clips and output checks shared by the encoding action tests.

use std::path::{Path, PathBuf};

/// A 3-frame 4000x3000 H.265 clip, larger than the H.264 encoder accepts.
pub(crate) fn large_h265_clip() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/h265_4000x3000.mp4")
}

/// A 2 s 64x64 H.264 clip at 10 fps.
pub(crate) fn h264_clip() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../vms-media/tests/fixtures/h264_64x64_2s.mp4")
}

/// True when Cisco's OpenH264 is configured for H.264 encoding; tests that
/// need it skip otherwise.
pub(crate) fn openh264() -> bool {
    let set = std::env::var_os("REEFLOW_OPENH264").is_some();
    if !set {
        eprintln!("skipped: REEFLOW_OPENH264 is not set");
    }
    set
}

/// A fresh output path in the temp dir.
pub(crate) fn output(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{name}_{}.mp4", uuid::Uuid::new_v4()))
}

/// Asserts that `path` is H.264 from [`large_h265_clip`]: scaled down to even
/// sizes within OpenH264's limit, at the source's 4:3 aspect ratio. A GPU
/// encoder may take the source's size as it is.
pub(crate) fn assert_scaled_h264(path: &Path) {
    let v = vms_media::video_info(path).expect("a video track");
    assert_eq!(v.codec, "h264");
    let (w, h) = (v.width, v.height);
    let gpu = vms_media::reeflow_encode::h264_encoder().is_some_and(|e| e != "openh264");
    assert!(
        vms_core::video_encoding::fits_h264(w, h) || (gpu && (w, h) == (4000, 3000)),
        "{w}x{h}"
    );
    assert_eq!((w % 2, h % 2), (0, 0), "{w}x{h}");
    assert!(
        (f64::from(w) / f64::from(h) - 4.0 / 3.0).abs() < 0.01,
        "{w}x{h}"
    );
}
