### Added

- `POST /cameras/{id}/restream/start` returns `scheme` (`rtsp` or `rtsps`) and `tls_fingerprint_sha256` (the certificate to pin for RTSPS, `null` for plain RTSP). Today it is always `rtsp` and `null`.
- New settings `rtsp.tls` (`VMS_RTSP__TLS`) and `rtsp.allow_outside` (`VMS_RTSP__ALLOW_OUTSIDE`) for an RTSPS restream with the API certificate. The media SDK doesn't serve RTSPS yet, so `rtsp.tls = true` stops startup with an error, and the restream stays plain RTSP for the local network.
- Each install records its default restream scheme on first start. Installs made before RTSPS is available keep plain RTSP after the upgrade that brings it, and a startup warning says how to switch.
