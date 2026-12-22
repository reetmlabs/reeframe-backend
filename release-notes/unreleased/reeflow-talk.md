### Added

- WebRTC sessions on reeflow talk to cameras over the camera's ONVIF audio backchannel, with `talk.request` and `talk.release` on the session's `ctl` DataChannel. One session talks to a camera at a time, and talk ends after 60 seconds of silence. Every session with a valid site token may talk. Every talk start, stop and refusal is written to the audit log, the `audit` log target. Main streams on reeflow ask cameras for the backchannel and connect without it when a camera refuses.
