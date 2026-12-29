### Security

- Changing a camera's `rtsp_url` or `sub_rtsp_url` to a host it didn't use before now needs the camera `password` in the same `PATCH /cameras/{id}`, when a password is stored. Otherwise the request gets `400` and nothing changes, so the stored password isn't sent to a new server. Port or path changes on the same host don't need it.
- Camera user names and passwords are percent-encoded in RTSP URLs, so characters such as `@`, `:`, `/` or `#` in a password no longer break the URL.
