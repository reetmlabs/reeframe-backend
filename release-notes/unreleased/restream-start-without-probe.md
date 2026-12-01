### Fixed

- Starting a restream no longer opens an extra connection to the camera to find its codec. On cameras that allow two connections, a restream start failed after about 10 s when recording and motion detection already used both, or when only motion detection was running.
