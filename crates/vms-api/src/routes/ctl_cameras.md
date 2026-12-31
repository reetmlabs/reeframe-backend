# Camera list on `ctl`

A live session's client can list the cameras on the session's `ctl` DataChannel, without the REST API. This is for the browser web app, whose only connection to the backend is a Coordinator session. The messages follow the `ctl` rules in `live_sessions.md`: one JSON object each, with `id`, `type` and `v` (always `1`).

The backend answers these on sessions opened with `POST /live/sessions` and on Coordinator sessions alike.

## `cameras.list`

Request:

```json
{"id":7,"type":"cameras.list","v":1,"after":null}
```

- `after`: `null` (or left out) for the first page, else the `next` of the previous reply.

Reply:

```json
{"id":7,"type":"cameras","v":1,"cameras":[{"id":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","name":"Front door","groups":["Outside"],"state":"online","has_sub":true}],"next":null}
```

- `cameras`: the enabled cameras, ordered by `id`. Sort them for display yourself.
  - `id`: the camera's id, as `live.start` takes it.
  - `name`: up to 128 characters; longer names are cut.
  - `groups`: the camera's groups, at most 16, each up to 64 characters.
  - `state`: `online` while video flows, `offline` while the backend wants the stream but it is down, `unknown` otherwise (not opened yet).
  - `has_sub`: whether the camera has a sub stream.
- `next`: `null` on the last page, else the cursor to pass as `after` for the next page.
- A page holds at most 50 cameras, and fewer when needed to keep the reply under the 16 KiB `ctl` limit.

The list never carries RTSP URLs, hosts, usernames or passwords.

The session's user needs the `live.view` permission, which all four built-in roles have. The list is the same for every user who has it.

## `cameras.changed`

Pushed when the list the session's user may see changes:
- a camera is added or removed, or enabled or disabled;
- a camera is renamed, or its groups or sub stream change.

A change to the user's role or account closes their live sessions instead (see `live_sessions.md`); the client then opens a new session and lists again.

```json
{"id":null,"type":"cameras.changed","v":1}
```

It carries no list. Ask again with `cameras.list` from the first page. A change in `state` alone is not pushed. Several changes may come as one push.

## Errors

```json
{"id":7,"type":"error","v":1,"code":"denied","message":"listing cameras needs live.view"}
```

| code | when |
|---|---|
| `bad_message` | `id` is not a number or a string of at most 64 bytes (then the reply's `id` is `null`), or `after` is not `null` or a `next` from a reply |
| `bad_version` | `v` is not `1` |
| `denied` | the session's user lacks `live.view`, or the session is not known |
| `unavailable` | the backend could not read its camera list; try again |
