### Security

- Webhooks, Slack webhooks, polled APIs, SFTP, SMTP, S3 endpoints, MQTT and Home Assistant no longer connect to loopback, link-local (including `169.254.169.254`), unspecified or multicast addresses, whether written as an address or reached through a host name. Redirects are checked too. LAN addresses still work. To allow one of these addresses, such as a broker on the same machine, add it to `network.outbound_allowlist` (`VMS_NETWORK__OUTBOUND_ALLOWLIST='["127.0.0.1"]'`).
- Local destinations and file watchers only use folders under `files.allowed_roots`, by default `/var/lib/reeframe`. **Upgrade note:** a destination or watcher pointing elsewhere, such as a NAS mount, fails until its folder is added (`VMS_FILES__ALLOWED_ROOTS='["/var/lib/reeframe","/mnt/nas"]'`).
- The backend refuses to start when `auth.jwks_url` isn't an https URL.
