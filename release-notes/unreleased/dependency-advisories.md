### Dependency advisories

- SeaORM 2.0.4 with SQLx 0.9, which brings SQLite through libsqlite3-sys 0.40 and drops rsa 0.9 from the MySQL driver.
- JWTs are signed and checked with aws-lc-rs, like the rest of the TLS and crypto, instead of the RustCrypto backend. That drops rsa 0.9, the old elliptic-curve crates and ed25519-dalek 2 from the build.
- The site key uses ed25519-dalek 3. Existing keys load unchanged.
- Time zones (cron triggers, daily recording coverage, the host time zone in the system health) come from jiff instead of chrono-tz. jiff reads the system's tzdata, so zone rules follow OS updates, and falls back to a bundled copy where the system has none (as in the Docker image).
- url 2.5.9 and webpki-root-certs 1.0.12.
- The remaining advisories are ignored in `deny.toml`, each with its reason. chrono is used by SeaORM, SQLx and others. proc-macro-error2 is build-time only. ttf-parser only reads our embedded font. rustls-webpki 0.102 and rustls-pemfile come with the MQTT client but don't run, since MQTT TLS uses our own rustls setup.
