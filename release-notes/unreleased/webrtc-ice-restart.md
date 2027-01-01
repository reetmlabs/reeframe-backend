### What's new

- `PATCH /live/sessions/{id}` restarts ICE on a running WebRTC session: send an ICE-restart offer (`application/sdp`) and get the new answer. The session id, its `ctl` channel and what each mid plays stay, so a client whose network changed gets video back without opening a new session. Sessions opened through the Coordinator restart the same way, with another `session_offer` for the same session id.
- When `webrtc.announce_ip` is unset, the backend looks the LAN address up again every 10 seconds and logs a warning when it changes, since new WebRTC sessions still get the old address until a restart.
