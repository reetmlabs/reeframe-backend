### What's new

- `GET /system/health` reports the host's time zone as an IANA name (`timezone`, such as `Europe/Berlin`), read from `TZ`, then the `/etc/localtime` link, then `/etc/timezone`, and `UTC` when none names a known zone. Recordings still follow `recordings.timezone`.
