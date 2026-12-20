### Changed

- `transcode`, `watermark` and `merge_clips` always run on reeflow encode sessions, whatever `media.engine` says; the GStreamer pipelines for them are removed. H.264 needs Cisco's OpenH264 binary at the path in `REEFLOW_OPENH264`; AV1 is encoded with SVT-AV1 in reeflow's FFmpeg.

### Removed

- AV1 clips can no longer be watermarked, merged or transcoded: only H.264 and H.265 inputs are decoded, and an AV1 input fails with an error saying so. Before, `watermark` and `merge_clips` kept AV1 input as AV1.
