### Added

- An activity log of who did what, when and from where: sign-in and sign-out (with failures), user and role changes, API keys, camera add/edit/delete, recording start and stop, retention changes, exports and clip downloads, pipeline changes and runs, sources and destinations, settings changes and config uploads, restream credential reads, talk, and site pairing (`vms-daemon enroll`). Each entry has the user and role, the action, the target, the result (success, denied or failed) and the client address. Passwords, tokens and secrets are never logged.
- `GET /audit/events` (filters, text search, newest first, cursor pages) and `GET /audit/actions` for the desktop app's Audit area, for Admins and Auditors. `POST /auth/logout` records a sign-out.
- `audit.retention_days` (default 90, at most 90 on Community) and `GET/PATCH /audit/settings`.
- `POST /audit/export`, `GET /audit/reports` and `POST /audit/redactions`, and a retention past 90 days, answer `403 pro_required` on Community.
