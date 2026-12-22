### What's new

- The activity log records live viewing and playback once per viewing session, with the camera and the quality or time range: a restream start or playback over HTTP, the first frames a remote WebRTC session plays of a camera, and the start of each remote session. More requests from the same user for the same camera within 10 minutes, and clip ranges during playback, make no new entry. Remote talk entries now name the user instead of the session id.
- Activity log entries keep the target's name as it was, such as the camera's name, in `target_name`, and the search finds it.
- Two new permissions: `health.read` (Admin, Auditor, Operator) for `GET /system/health` and `GET /system/logs`, the daemon's recent log lines; and `ptz.control` (Admin, Operator) for `POST /cameras/{id}/ptz`, which answers 501 until PTZ control is implemented.
- `GET /roles` lists the four fixed roles with their permissions. Creating, changing and deleting custom roles (`POST /roles`, `PATCH`/`DELETE /roles/{id}`) is a Pro feature and answers `pro_required` (`roles.custom`) on Community.
- `POST /audit/export` takes the filters of `GET /audit/events` and a `format` (`csv` or `json`), and `POST /audit/redactions` takes `{"event_ids": [...]}`. Invalid bodies answer 400; valid ones still answer `pro_required` on Community.
