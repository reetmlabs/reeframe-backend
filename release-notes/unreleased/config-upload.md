### Security

- `POST /system/config-file` accepts only the dynamic settings listed in `GET /system/settings`. A file with any other key, such as `encryption_key`, `[database]`, `[api]` TLS options, `[network]` or `[files]`, is rejected with `400` and the list of keys that aren't allowed. The upload no longer replaces `reeframe.toml` or writes a backup; its settings are stored like `PATCH /system/settings`. Settings the file leaves out keep their value instead of being reset to defaults.
