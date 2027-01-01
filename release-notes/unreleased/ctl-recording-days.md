### What's new

- `recordings.days` on a live session's `ctl` channel lists the days a camera has recordings on, with seconds recorded per day, and the time of its earliest recording. A web app that reaches the backend only through the Coordinator can now draw a playback calendar. It needs `recordings.read`, covers up to 366 days per request, and uses the same daily coverage as `GET /cameras/{id}/recordings/daily-summary`.
- `cameras.list` on `ctl` gives each camera's `time_zone`: the IANA zone its recording days are counted in (the camera's own, else `recordings.timezone`). A change of a camera's time zone pushes `cameras.changed`.
