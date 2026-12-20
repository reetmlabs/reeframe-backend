### Added

- With `media.engine = "reeflow"`, WebRTC sessions from the Coordinator run on reeflow's WebRTC server: one session shows several cameras, each picked by the client over the session's `ctl` DataChannel, starting on the sub stream and moving up to main as bandwidth allows. All sessions share one UDP port, `webrtc.udp_bind` (default `0.0.0.0:8556`), offered to clients at `webrtc.announce_ip` or the primary LAN address. The `session_*` messages are unchanged.
