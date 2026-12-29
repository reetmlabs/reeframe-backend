### Security

- The API now serves HTTPS on port 8080. Without a configured certificate (`api.tls_cert_file`, `api.tls_key_file`) the backend generates a self-signed one on its first start and keeps it in `tls/` in `data_dir` (`VMS_DATA_DIR`, default the working directory), with the key readable only by the service user. The daemon logs the certificate's SHA-256 fingerprint at startup, `vms-daemon fingerprint` prints it, and the Debian package prints it after installing. Clients pin it.
- Plain HTTP (`api.tls = false`) is only allowed on a loopback address, for a reverse proxy on the same machine, unless `api.allow_insecure_http = true`.
- Upgrading: clients must switch to `https://` and accept the new certificate's fingerprint. The Docker image now runs in `/var/lib/reeframe`, so relative paths such as the site identity land in the data volume.
