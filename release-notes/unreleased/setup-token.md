### Security

- Creating the first admin now needs a one-time setup token. On a fresh install the daemon makes it, prints it to the console (the journal under systemd) and keeps it in `setup-token` in `data_dir` with mode 600. After installing, the Debian package prints where the file is (`sudo cat /var/lib/reeframe/setup-token`), not the token, since apt keeps its output in `/var/log/apt/term.log`, which the adm group can read.
- `POST /auth/setup` takes a `setup_token` field. On a fresh install it answers `401` without one, `403` with a wrong one and `201` on success; once a user exists it answers `409`, whatever the token. Counting the users and creating the admin run in one transaction, and the token file is deleted once the admin exists.
