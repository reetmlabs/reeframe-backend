### Added

- With the `reeflow-decode` build feature and `media.engine = "reeflow"`, the `transcode` action encodes H.264 and AV1 to MP4 on a reeflow encode session, in process: the clip is decoded at the output size and encoded with Cisco's OpenH264 (set `REEFLOW_OPENH264` to its path) or SVT-AV1. VP9, other containers and the GStreamer engine still transcode on GStreamer.
