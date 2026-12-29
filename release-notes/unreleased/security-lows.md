### Security

- Webhook sources need a `shared_secret`. Creating one without it generates a 64-character secret and returns it once in the `POST /sources` response; later reads show `***`. Secrets you set must be at least 16 characters. **Upgrade note:** an existing webhook source without a secret answers `401` until one is set.
- `GET /metrics` needs an API key or bearer token unless the client is on the same machine (behind a trusted proxy, the forwarded client counts).
- Webhook destinations no longer log their URL or put it in run metadata.
- Email destinations with `tls` set to `none` refuse to send a user name or password.
