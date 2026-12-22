### Added

- `media.openh264_path` (default `/var/lib/reeframe/openh264/libopenh264.so`) names Cisco's OpenH264 library, and `/usr/lib/reeframe/fetch-openh264` downloads it from Cisco and checks Cisco's published SHA-256. The .deb runs it while installing (skip with `REEFRAME_NO_OPENH264=1`); it never ships the binary. The daemon logs at startup whether H.264 encoding is on.

### Changed

- Without OpenH264, `watermark` and `merge_clips` write AV1 instead of failing. `transcode` with `codec = "h264"` still fails, naming Cisco's file.
