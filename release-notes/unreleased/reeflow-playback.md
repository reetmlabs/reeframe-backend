### Added

- WebRTC sessions on reeflow play recordings over the session's `frames` DataChannel: a keyframe index over a time range, and frames from the keyframe at or before a time, read from the Chunks without decoding. Chunks recorded by either engine play. With the `reeflow-decode` build feature, sessions also get still JPEGs of a camera now or of a recorded frame. Every session with a valid site token may play, and each request is logged.
