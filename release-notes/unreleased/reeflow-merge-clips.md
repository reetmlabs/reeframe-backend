### Added

- With the `reeflow-decode` build feature and `media.engine = "reeflow"`, `merge_clips` merges H.264 and H.265 clips into an H.264 MP4 on a reeflow encode session. Gaps are skipped, as before. Other inputs and containers still merge on GStreamer.
