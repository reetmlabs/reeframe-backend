### Removed

- `transcode` no longer encodes VP9, and `transcode` and `merge_clips` write only MP4. A pipeline with `codec = "vp9"` or an `output_format` other than `mp4` (such as `mkv`, `webm`, `avi` or `ts`) now has a validation error that names the setting and cannot be enabled. A job that still runs with one fails without encoding anything. Before, unknown formats fell back to MP4 with the requested file extension.
