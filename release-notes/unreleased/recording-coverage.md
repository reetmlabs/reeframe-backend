### What's new

- `GET /recordings/coverage?camera_id=a,b&from=&to=` returns, for each camera (or every camera when `camera_id` is left out), the merged recording intervals in a window of up to 7 days: `start`, `end` and `open`, which is true while the camera is still recording into the last interval and its `end` is the time of the reply. Gaps of up to 5 seconds are joined. It reads only chunk start and end times through the camera and time index, so a timeline can poll it for many cameras. Needs `recordings.read`.
