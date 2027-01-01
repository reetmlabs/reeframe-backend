### What's new

- `recordings.ranges` on `ctl` gives the recorded stretches of a camera in a window of up to 7 days, and whether it records now, for a playback timeline. It is the `ctl` counterpart of `GET /recordings/coverage`: a few bytes per stretch instead of the 24 bytes per GOP of `playback.index`. It needs `recordings.read`.

### Changed

- `cameras.list` on `ctl` now lists disabled cameras too, with `"enabled": false`, so their recordings can be found and played. Each entry also says whether the camera records now (`recording`). A client that only shows live video should skip entries with `enabled` false: `live.start` on them gets `unknown_camera`.
