### Changed

- The `.deb` packages, the `.tar.gz` archives and the Docker image ship the reeflow SDK library with its LGPL FFmpeg (with Opus, SVT-AV1 and libva) in `/usr/lib/reeframe/reeflow`, and no longer depend on GStreamer. The bundled gst-libav, the service's GStreamer plugin folder and its environment variables are gone. The archives carry the reeflow libraries and `fetch-openh264`; see their `README.txt`.
- The Docker image exposes 8556/udp for WebRTC media. It builds from the repository alone (`docker compose up -d --build`), downloading the signed reeflow SDK release.
- Packages and the image are built for amd64 only, since the reeflow SDK has no arm64 build yet.
- Building from source downloads the reeflow SDK with `dist/sdk/fetch-sdk.sh`; the build checks its signature and checksum.
