### Added

- With the `reeflow-decode` build feature and `media.engine = "reeflow"`, `watermark` burns its text into H.264 and H.265 clips on a reeflow encode session, written as H.264 MP4. The text is drawn with the DejaVu Sans font built into the binary, white with a black outline, `font_size` in pixels. AV1 inputs are still watermarked on GStreamer.

### Fixed

- reeflow encode sessions replace an output file of the same name instead of failing, and scale H.264 output to fit 3840x2160 (either orientation), the largest frame OpenH264 encodes.
