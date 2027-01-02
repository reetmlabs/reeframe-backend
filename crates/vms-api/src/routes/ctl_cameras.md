# Camera list and recording days on `ctl`

A live session's client can list the cameras, and the days each has recordings on, on the session's `ctl` DataChannel, without the REST API. This is for the browser web app, whose only connection to the backend is a Coordinator session. The messages follow the `ctl` rules in `live_sessions.md`: one JSON object each, with `id`, `type` and `v` (always `1`).

The backend answers these on sessions opened with `POST /live/sessions` and on Coordinator sessions alike.

## `cameras.list`

Request:

```json
{"id":7,"type":"cameras.list","v":1,"after":null}
```

- `after`: `null` (or left out) for the first page, else the `next` of the previous reply.

Reply:

```json
{"id":7,"type":"cameras","v":1,"cameras":[{"id":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","name":"Front door","groups":["Outside"],"state":"online","has_sub":true,"time_zone":"Europe/Berlin"}],"next":null}
```

- `cameras`: the enabled cameras, ordered by `id`. Sort them for display yourself.
  - `id`: the camera's id, as `live.start` takes it.
  - `name`: up to 128 characters; longer names are cut.
  - `groups`: the camera's groups, at most 16, each up to 64 characters.
  - `state`: `online` while video flows, `offline` while the backend wants the stream but it is down, `unknown` otherwise (not opened yet).
  - `has_sub`: whether the camera has a sub stream.
  - `time_zone`: the IANA name of the zone the camera's recording days are counted in (`recordings.days`, below): the camera's own time zone, else the backend's `recordings.timezone`, else `UTC`. Use it to show the camera's local time and to pick a day for playback.
- `next`: `null` on the last page, else the cursor to pass as `after` for the next page.
- A page holds at most 50 cameras, and fewer when needed to keep the reply under the 16 KiB `ctl` limit.

The list never carries RTSP URLs, hosts, usernames or passwords.

The session's user needs the `live.view` permission, which all four built-in roles have. The list is the same for every user who has it.

## `cameras.changed`

Pushed when the list the session's user may see changes:
- a camera is added or removed, or enabled or disabled;
- a camera is renamed, or its groups, sub stream or time zone change.

A change to the user's role or account closes their live sessions instead (see `live_sessions.md`); the client then opens a new session and lists again.

```json
{"id":null,"type":"cameras.changed","v":1}
```

It carries no list. Ask again with `cameras.list` from the first page. A change in `state` alone is not pushed. Several changes may come as one push.

## `recordings.days`

The days a camera has recordings on, for a playback calendar, and its earliest recording, to know how far back to go. The session's user needs `recordings.read`, like playback.

Request:

```json
{"id":9,"type":"recordings.days","v":1,"camera":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","from":"2026-12-01","to":"2027-01-01"}
```

- `camera`: the camera's id. Disabled cameras, which `cameras.list` leaves out, can be asked for too: their recordings stay.
- `from`, `to`: the first day and the day after the last, as `yyyy-mm-dd` in the camera's `time_zone`, at most 366 days apart. Left out or `null`: `to` is the day after today, or `from` plus 366 days if that comes first; `from` is `to` less 366 days. So a request with neither covers the last 366 days up to today.

Reply:

```json
{"id":9,"type":"recordings.days","v":1,"camera":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","time_zone":"Europe/Berlin","from":"2026-12-01","to":"2027-01-01","earliest":1767085200000000,"days":[["2026-12-30",86400],["2026-12-31",3600]]}
```

- `time_zone`: the zone the days are counted in, as in `cameras.list`.
- `from`, `to`: the range the reply covers.
- `earliest`: the start of the camera's oldest recording still kept, in µs since 1970, or `null` when it has none. Ask for older ranges down to its day.
- `days`: the days in the range with recordings, oldest first, each as `[day, seconds]`. A recording counts on the day it starts on. `seconds` is the time recorded in the day's finished stretches of recording; the stretch still being written counts 0 until it stops or the day ends, so for a camera that records all the time today shows 0 while earlier days show their full time. A day whose recordings retention deleted is left out.
- The days are those of the backend's daily coverage, which it updates about every 2 minutes, so a new day shows up within about 2 minutes of its first recording. The same data is behind `GET /cameras/{id}/recordings/daily-summary`.
- A reply for 366 days is about 8 KiB.

## Errors

```json
{"id":7,"type":"error","v":1,"code":"denied","message":"listing cameras needs live.view"}
```

| code | when |
|---|---|
| `bad_message` | `id` is not a number or a string of at most 64 bytes (then the reply's `id` is `null`), `after` is not `null` or a `next` from a reply, `camera` is not a camera id, or `from` or `to` is not `null` or a `yyyy-mm-dd` date |
| `bad_version` | `v` is not `1` |
| `bad_range` | `from` is not before `to`, or they are more than 366 days apart |
| `denied` | the session's user lacks `live.view` (`cameras.list`) or `recordings.read` (`recordings.days`), or the session is not known |
| `unknown_camera` | `recordings.days` for a camera the backend doesn't have |
| `unavailable` | the backend could not read its camera list or recording days; try again |
