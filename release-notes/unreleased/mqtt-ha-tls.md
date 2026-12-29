### Security

- MQTT sources connect over TLS when the port is 8883 or the config sets `"tls": true`. Optional `ca_cert` (PEM) adds a private CA to the system's roots, and `client_cert` and `client_key` (PEM) present a client certificate. `client_key` is stored encrypted like other credentials.
- Home Assistant sources connect over TLS for `wss://` URLs, with the same optional `ca_cert`.
- TLS uses rustls with aws-lc-rs.
- A warning is logged when an MQTT source sends a username or password without TLS, or a Home Assistant source sends its token over `ws://`.
