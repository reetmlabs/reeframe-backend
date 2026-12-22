### What's new

- `GET /system/health` reports, per camera, the last stream error and when it happened, and the measured frame rate and video bitrate of the main stream (`fps`, `bitrate_kbps`; `null` without video). It also reports the backend process's CPU share of the host and resident memory (`process`), and the host's total and available memory (`memory`). Still `health.read`; no history is kept.
