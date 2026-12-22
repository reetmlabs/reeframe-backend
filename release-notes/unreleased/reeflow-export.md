### Changed

- Recording exports copy samples with reeflow's MP4 reader and writer instead of a GStreamer pipeline. Chunks recorded by either engine export, and a trimmed start still begins on the keyframe at or before it. Chunks whose codec settings differ from the first chunk now fail with a message naming the file.
- The startup check of unfinished recordings reads each file's MP4 index instead of probing it with GStreamer.
