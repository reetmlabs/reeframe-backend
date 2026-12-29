### Security

- The JWT secret is no longer stored in the database. A configured `auth.jwt_secret` (config file or `VMS_AUTH__JWT_SECRET`) wins. Without one, the daemon generates a secret into `jwt-secret` in `data_dir` with mode 600, so the variable is now optional. A secret an older version stored in the database moves to that file on the first start, and the database copy is deleted.
- The secret must be at least 32 bytes. A shorter configured secret stops startup. `PATCH /system/settings` refuses a shorter one, writes an accepted one to the file for the next start, and answers `409` while the config file or environment sets it. A config-file upload no longer carries it into the database.
