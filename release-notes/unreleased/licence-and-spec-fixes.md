### What's new

- `GET /system/licence` tells any signed-in user the edition (`community` or `pro`), when the licence ends (`valid_until`, `null` on Community) and the Pro features it unlocks (`features`, empty on Community).

### Changes

- `POST /audit/export` on Pro answers the export as a file download (CSV, or a JSON array of activity log entries), and `GET /audit/reports` answers `{"reports": [...]}` with each report's id, title, period, generation time and download URL. Community still answers 403 `pro_required` for both. The Pro hooks (`AuditCompliance::export` and `reports`) now return these types.

### Fixes

- The OpenAPI spec types the role id of `/roles/{id}` as a string (`admin`, `auditor`, `operator`, `viewer` or a custom role's id) rather than a UUID, and marks the body of `POST /events/{id}/acknowledge` optional.
