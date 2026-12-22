### Added

- Cameras on the reeflow engine fill the pre-event ring buffer, so `extract_clip` works for them as before. The buffer gets each frame as an Annex B access unit with the parameter sets before every keyframe, like the GStreamer branch gives.
