### Added

- Four fixed roles for local users: Admin, Auditor, Operator and Viewer. Existing admins stay Admin and viewers stay Viewer. Every endpoint checks the caller's role and answers `403` with `{"error", "code": "forbidden", "permission"}` when it lacks the permission.
- `GET/POST /users` and `GET/PATCH/DELETE /users/{id}` manage local users (Admin; Auditors may list them). Anyone may change their own password with the current one.
- `GET /auth/me` lists the caller's permissions.
- Coordinator tokens keep their Auditor and Operator roles instead of becoming Viewer.
- Pro features on Community answer `403` with `{"code": "pro_required", "message", "feature", "learn_more_url"}`, described in `docs/openapi.yaml`.
