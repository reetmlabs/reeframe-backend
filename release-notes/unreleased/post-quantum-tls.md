### Security

- TLS connections the backend makes now use rustls with aws-lc-rs instead of ring and the system's OpenSSL. They offer the hybrid post-quantum key exchange X25519MLKEM768 first and fall back to X25519 or P-256. This covers the Coordinator's control channel (QUIC and WebSocket), enrollment, token keys, webhooks and other HTTP calls, S3, SMTP, and MySQL and PostgreSQL. HTTP clients and SMTP now trust the system's root certificates through rustls. SFTP still uses libssh2 with OpenSSL.
