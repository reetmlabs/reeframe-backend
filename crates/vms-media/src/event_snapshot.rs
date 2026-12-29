//! Pictures of camera events: one JPEG per event in `snapshots/cam_<id>/`
//! under the recording directory, with the nearest timeline thumbnail as a
//! fallback.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use uuid::Uuid;

/// How far from an event a timeline thumbnail may be to stand in for it.
pub const THUMBNAIL_WINDOW_MS: i64 = 5_000;

/// The folder of a camera's event pictures.
pub fn dir(recording_dir: &Path, camera_id: Uuid) -> PathBuf {
    recording_dir
        .join("snapshots")
        .join(format!("cam_{}", camera_id.as_simple()))
}

/// Where the picture of one event is kept.
pub fn path(recording_dir: &Path, camera_id: Uuid, event_id: Uuid) -> PathBuf {
    dir(recording_dir, camera_id).join(format!("{}.jpg", event_id.as_simple()))
}

/// The timeline thumbnail closest to `at_ms` (Unix milliseconds), if one is
/// within [`THUMBNAIL_WINDOW_MS`]. Thumbnails are named `<ms>.jpg`.
pub fn thumbnail_near(recording_dir: &Path, camera_id: Uuid, at_ms: i64) -> Option<PathBuf> {
    let dir = recording_dir
        .join("thumbnails")
        .join(format!("cam_{}", camera_id.as_simple()));
    std::fs::read_dir(&dir)
        .ok()?
        .filter_map(|e| {
            let name = e.ok()?.file_name();
            let ms: i64 = name.to_str()?.strip_suffix(".jpg")?.parse().ok()?;
            let d = (ms - at_ms).abs();
            (d <= THUMBNAIL_WINDOW_MS).then_some((d, ms))
        })
        .min()
        .map(|(_, ms)| dir.join(format!("{ms}.jpg")))
}

/// The event's own picture, or else a nearby timeline thumbnail.
pub fn find(recording_dir: &Path, camera_id: Uuid, event_id: Uuid, at_ms: i64) -> Option<PathBuf> {
    let own = path(recording_dir, camera_id, event_id);
    if own.is_file() {
        return Some(own);
    }
    thumbnail_near(recording_dir, camera_id, at_ms)
}

/// Deletes the camera's event pictures written before `cutoff` and returns
/// how many. Blocking.
pub fn purge_older_than(recording_dir: &Path, camera_id: Uuid, cutoff: SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(dir(recording_dir, camera_id)) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|e| {
            e.metadata()
                .and_then(|m| m.modified())
                .is_ok_and(|t| t < cutoff)
        })
        .filter(|e| std::fs::remove_file(e.path()).is_ok())
        .count()
}

/// Deletes every event picture of a camera. Blocking.
pub fn remove_camera(recording_dir: &Path, camera_id: Uuid) {
    let _ = std::fs::remove_dir_all(dir(recording_dir, camera_id));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_picture_first_then_nearest_thumbnail_within_the_window() {
        let root = std::env::temp_dir().join(format!("vms-event-snap-{}", Uuid::new_v4()));
        let (cam, event) = (Uuid::new_v4(), Uuid::new_v4());
        let thumbs = root
            .join("thumbnails")
            .join(format!("cam_{}", cam.as_simple()));
        std::fs::create_dir_all(&thumbs).unwrap();
        for ms in [10_000, 14_000, 30_000] {
            std::fs::write(thumbs.join(format!("{ms}.jpg")), b"t").unwrap();
        }
        assert_eq!(
            find(&root, cam, event, 13_000),
            Some(thumbs.join("14000.jpg"))
        );
        assert_eq!(find(&root, cam, event, 22_000), None);

        let own = path(&root, cam, event);
        std::fs::create_dir_all(own.parent().unwrap()).unwrap();
        std::fs::write(&own, b"j").unwrap();
        assert_eq!(find(&root, cam, event, 22_000), Some(own.clone()));

        let later = SystemTime::now() + std::time::Duration::from_secs(60);
        assert_eq!(purge_older_than(&root, cam, later), 1);
        assert!(!own.exists());
        std::fs::remove_dir_all(root).ok();
    }
}
