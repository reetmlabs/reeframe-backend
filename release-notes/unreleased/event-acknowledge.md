### What's new

- `GET /events` lists camera events across cameras, newest first, with filters for cameras, types, time and `acknowledged=false` for the unacknowledged ones, and a cursor for paging.
- Admins and Operators (`events.acknowledge`) acknowledge events with `POST /events/{id}/acknowledge` or, for several, `POST /events/acknowledge`, with an optional note. Event reads return who acknowledged an event, when, and the note, and the activity log records each acknowledgement.
