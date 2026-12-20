# Video encoding

The `transcode`, `watermark` and `merge_clips` actions decode their input and encode it again. Everything else (recording, live view and the restream, motion detection, thumbnails and snapshots) never encodes video.

## Encoders

The actions run on the reeflow SDK's file encode: the input is decoded, scaled, given the watermark overlay if any, encoded and written as MP4.

| Output | Encoder |
|---|---|
| H.264 | A GPU encoder when one opens: VA-API (`h264_vaapi`, through the host's libva driver on `/dev/dri/renderD128` to `renderD135`), then NVENC (`h264_nvenc`, NVIDIA's driver 530.41 or newer). Otherwise Cisco's OpenH264 2.6.0 or 2.7.0 binary, loaded at run time from `media.openh264_path` (or `REEFLOW_OPENH264` when set) |
| AV1 | SVT-AV1, in the reeflow SDK's LGPL FFmpeg |

There is no H.265 or VP9 encoder. Only H.264 and H.265 inputs are decoded; an AV1 input fails with an error saying so. Every output is MP4.

Reeframe never ships OpenH264: Cisco's patent licence covers the binary only when it is downloaded from Cisco. The .deb downloads it while installing, with `/usr/lib/reeframe/fetch-openh264`, which checks Cisco's published SHA-256; run it again any time (in Docker: `docker exec <container> /usr/lib/reeframe/fetch-openh264`). It is found by the next job, without a restart. OpenH264 Video Codec provided by Cisco Systems, Inc.

Without a GPU encoder or OpenH264, `transcode` to H.264 fails with an error that names Cisco's file, and `watermark` and `merge_clips` write AV1 instead of H.264. Recording, live view, motion detection, thumbnails and snapshots never need it. The daemon logs at startup whether H.264 encoding is on.

## transcode

| Setting | Values |
|---|---|
| `codec` | `h264` or `av1`. `vp9`, `h265`, `hevc` and any other value are rejected. |
| `output_format` | `mp4`. `mkv`, `webm`, `avi`, `ts` and any other value are rejected. |
| `bitrate_kbps` | Target bitrate in kilobits per second. |
| `preset` | For H.264, an x264 speed preset mapped to OpenH264's complexity: `ultrafast`, `superfast` and `veryfast` to low; `faster`, `fast`, `medium` or empty to medium; `slow`, `slower`, `veryslow` and `placebo` to high. Other values are rejected. Ignored for AV1. |
| `resolution` | `WxH`, or unset to keep the input size. For H.264 at most 9,437,184 pixels (see below). |

A pipeline with an unsupported setting has a validation error and cannot be enabled. A job that still runs with one fails without encoding anything.

## watermark and merge_clips

The output is H.264 when a GPU encoder or OpenH264 is available, and AV1 otherwise. Neither action has a codec setting.

| Setting | Values |
|---|---|
| `bitrate_kbps` | Optional H.264 bitrate in kilobits per second, from 100 to 100000. Other values are rejected. Used for AV1 output as well. |
| `output_format` | `merge_clips` only: `mp4`. Other values are rejected. |

Without `bitrate_kbps`, the H.264 bitrate follows the output frame size (after any scaling, see below): 4000 kbps at 1920x1080 and 12000 kbps at 3840x2160, growing with the pixel count to the power log4(3), about 0.79, and rounded to 100 kbps. It stays between 300 and 16000 kbps.

| Output | Default bitrate |
|---|---|
| 1280x720 | 2100 kbps |
| 1920x1080 | 4000 kbps |
| 2560x1440 | 6300 kbps |
| 3840x2160 | 12000 kbps |
| 4096x2304 | 13300 kbps |

If the input size can't be read, the 1920x1080 default is used.

## H.264 limits

- **Frame size:** a GPU encoder takes the size as it is. OpenH264 encodes frames that fit 3840x2160 in either orientation; larger video, such as 4000x3000 from a 12 MP camera, is scaled down to fit with the same aspect ratio and even sizes (2880x2160). In `transcode`, an explicit `resolution` above 9,437,184 pixels (4096x2304, the H.264 level 5.2 limit, counted with both sides rounded up to a multiple of 16) is rejected, and one that passes but does not fit 3840x2160 is scaled down to fit.
- **Odd sizes:** OpenH264 crops an odd width or height to the next even number, so 641x361 comes out as 640x360.
- **Bitrate:** the encoder does not skip frames, so very noisy video, such as a dark scene with heavy sensor noise, can come out well above the target bitrate.
- **Profile:** the output is Constrained Baseline with no B-frames, which every browser plays.
