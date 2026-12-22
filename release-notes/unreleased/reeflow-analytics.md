### Added

- With the `reeflow-decode` build feature, cameras on the reeflow engine run motion detection, thumbnails and snapshots, decoded in-process with reeflow's own LGPL FFmpeg: motion on the sub stream when there is one, in keyframes or full mode, thumbnails while recording, and JPEG or PNG snapshots of the main stream. The feature is off by default while GStreamer's AV1 encoder is in use, since the two link different SVT-AV1 versions.
