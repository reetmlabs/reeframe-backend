### What's new

- The backend raises system events into the events list, where they can be acknowledged like camera events: `camera_offline` (the stream was down for `events.camera_offline_after_secs`, default 30, with the last error) and `camera_online`, `disk_low` and `disk_recovered` (recording disk under `events.disk_low_percent`, default 5%), `pipeline_run_failed` (with the pipeline and the error) and `licence_expiring` (a Pro licence within `events.licence_warning_days`, default 14).
- Every event now has `severity` (`info`, `warning` or `error`), `subject` (`{type, id, name}` for a camera or a pipeline, or `null`), `message`, and `kind`, the system event kind or `null` for camera analytics events. `GET /events` filters by `severity`.

### Changes

- `camera_id` of an event is `null` for system events about no camera, such as `disk_low`.
- System events aren't written to the activity log, which records what people do; acknowledging one is.
