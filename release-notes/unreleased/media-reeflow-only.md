### Removed

- The GStreamer media engine is gone: every camera runs on reeflow, which records, restreams, feeds ring buffers and WebRTC, and decodes for motion detection, thumbnails and snapshots. The settings `media.engine`, `media.engine_overrides`, `rtsp.alt_bind` and `rtsp.client_threads` are ignored if still present. Builds always include reeflow decoding, so they need reeflow's FFmpeg (`FFMPEG_DIR`); the `reeflow-decode` build feature is removed.
- The daemon no longer loads or checks GStreamer plugins at startup. GStreamer is only used by tests, as a test camera and an independent reader.

### Changed

- A camera whose connection drops keeps recording into its chunk while reeflow redials, instead of closing the chunk and announcing the camera live again when it is back.
