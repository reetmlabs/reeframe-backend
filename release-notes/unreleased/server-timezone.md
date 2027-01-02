### Changed

- A camera without its own time zone now counts its recording days in the server's time zone when `recordings.timezone` is not set, instead of UTC. This applies to the daily coverage, `recordings.days` and the `time_zone` in `cameras.list`. The server's zone comes from `TZ`, else `/etc/localtime`, else `/etc/timezone`, as `GET /system/health` reports it; a Docker container without `TZ` or a mounted `/etc/localtime` still uses UTC. Set `recordings.timezone = "UTC"` to keep UTC.
