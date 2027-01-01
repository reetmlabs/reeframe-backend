### Changed

- `webrtc.max_sessions` (`VMS_WEBRTC__MAX_SESSIONS`) now defaults to 32 instead of 16, so a grid of more than 16 tiles, or two apps with 9 tiles each, no longer falls back to RTSP. A session costs little CPU and memory, because video is passed through; 32 viewers need the upload bandwidth of the streams they watch.
