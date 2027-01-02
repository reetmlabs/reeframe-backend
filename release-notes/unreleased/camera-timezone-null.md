### Fixed

- `PATCH /cameras/{id}/timezone` with `{"timezone": null}` clears the camera's time zone again, so its recording days go back to `recordings.timezone` or the server's zone. Before, `null` was treated like a missing field and the old zone stayed. An empty string also clears it now, and a camera already saved with an empty zone uses the default zone instead of UTC.
- `null` in `PATCH /cameras/{id}/retention-policy` clears the camera's retention overrides, and `null` as a pipeline's `description` clears it. Both kept the old value before.
