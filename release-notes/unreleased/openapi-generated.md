### What's new

- `docs/openapi.yaml` now covers the whole REST API, generated from the code: every endpoint with the permission and roles it needs, its path and query parameters, request bodies, responses and the shared error shapes. A test fails when the committed spec no longer matches the code.
- Each operation lists the success status its handler answers: `201` for creates, `202` for queued work, `204` for deletes and sign-out, `200` otherwise.
