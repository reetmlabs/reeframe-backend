# Live start latency, 2026-12-26

How long a camera takes to show a picture after it is dropped on a tile in the desktop app, where that time went, and what was changed.

## What is measured

Drop to first picture: from dropping a camera on a tile to the first decoded frame on screen. It has these parts:

1. **Start reply:** `POST /cameras/{id}/restream/start` until its reply.
2. **DESCRIBE:** the reader's RTSP DESCRIBE on `restream_url` until it answers 200.
3. **First keyframe:** until the first keyframe reaches the reader. A decoder can't show anything before one arrives.
4. **App open and decode:** the app opening the RTSP stream and decoding the first frame.

Parts 1 to 3 are measured from the backend's side with `live_start_probe.py`, an RTSP reader, in seconds from the start request. Drop to first picture is measured in the desktop app from its `reeframe.livetiming` log lines.

**Cold:** the camera's stream is closed when the start request is sent, so the backend first connects to the camera. **Warm join:** the stream is already running, because the camera records or another viewer watches, and a new viewer joins it.

## Setup

- Local stack: one backend on 127.0.0.1 and the desktop app, on one machine.
- One real camera. Its H.264 sub stream has a keyframe about every 4 s.
- Intel Core i7-10750H (6 cores, 12 threads), 31 GB RAM, Ubuntu 24.04.3 LTS, kernel 7.0, Rust 1.100, release build.
- Backend versions:
  - "before": main before the restream start change.
  - "restream start change": release note `restream-start-ready.md`.
  - "SDK 0.5.1": the move from reeflow SDK 0.3.0 to 0.5.1, release note `reeflow-sdk-0.5.1.md`.
- Desktop app (Qt 6.10.1) builds:
  - Qt Multimedia playback (3e68ca2).
  - Its own FFmpeg decoder, software (55ee3cf).
  - The same decoder with VA-API (c339ccc).

## Backend results

Seconds from the start request.

| Backend | Case | Start reply | DESCRIBE 200 | First keyframe |
|---|---|---|---|---|
| before, SDK 0.3.0 | cold | 0.001-0.008 | 0.03-0.16 | 3.25-4.4 |
| before, SDK 0.3.0 | warm join | immediate | immediate | 2.4-2.9 |
| restream start change, SDK 0.3.0 | cold | 0.001-0.009 | first try | 3.25-4.4 |
| SDK 0.5.1 | cold | 0.001-0.009 | 0.05-0.07, first try | 0.85-4.1 |
| SDK 0.5.1 | warm join | 0.001 | 0.001 | 0.001-0.002 |

- **Before**, while the camera's sub stream was refusing, the start still replied 200 at once and the app's DESCRIBE retries got 404 from the camera. With the restream start change, such a start answers an error.
- **With SDK 0.5.1**, a cold start is the camera's connect time plus the wait for its next keyframe. That's why the range is up to one keyframe interval wide.

## App results

Drop to first picture, all on the SDK 0.3.0 backend.

| App build | Drop to first picture |
|---|---|
| Qt Multimedia | 4.4, 7.4, 7.3, 7.3, 7.2 s |
| Own FFmpeg decoder, software | 2.7-3.3 s over 15 drops, median about 3.0 s |
| Own FFmpeg decoder, VA-API | 1.8-3.4 s |
| Both fixes (own decoder, SDK 0.5.1) | expected, not measured: a few hundred ms for a running stream; a cold start is bounded by the camera's keyframe interval |

- Earlier builds took 10 to 17 s, because a stall watchdog restarted opens that were slow.
- With its own decoder, the app opens the RTSP stream in 25 to 90 ms. It decodes within 5 ms of the keyframe arriving, so nearly all of the remaining time is the keyframe wait.

## WebRTC results

A WebRTC viewer joining a stream that is already running (the backend's RTSP restream of the camera), from its live request to the first frame after the first keyframe. It was measured with the SDK's `TestViewer` on loopback, in a session like the backend's: cameras picked over `ctl`, sub quality. 5 joins each.

| SDK | First moving picture |
|---|---|
| 0.5.1 | 1.3, 2.1, 2.8, 2.9, 6.6 s |
| 0.5.2 | 1.4, 1.6, 3.3, 3.5 s; one join had no moving picture within 8 s |

0.5.2 makes no difference here, because its GOP start covers WHEP sessions only. The wait is up to one keyframe interval, plus whatever the session's quality ladder adds at the start.

## Causes and fixes

- **Keyframe wait.** A new RTSP reader used to get the stream from the next keyframe on, up to one interval (about 4 s here) later. Since reeflow SDK 0.5.1, a new RTSP reader starts at the stream's current GOP: the whole GOP from its last keyframe, restamped, then live. SDK 0.5.2 starts WHEP viewers (one stream per session) the same way. The backend's WebRTC sessions, which pick cameras over `ctl` with a transceiver per camera, still start a camera at its next keyframe. Cameras' sub streams should send a keyframe every 1 s (see [docs/configuration.md](../../docs/configuration.md#camera-settings-for-live-view)), which bounds a cold start to the camera's connect time plus about 1 s.
- **Stream analysis in Qt Multimedia.** Qt Multimedia's FFmpeg backend analyzes the start of a stream for up to 5 s before it plays. The app now decodes with its own FFmpeg decoder, over TCP with `nobuffer` and a short analysis.
- **Early 404s.** The 404s on DESCRIBE came from the camera's sub stream refusing. The restream path is now served before the start reply, so DESCRIBE waits for the camera. A start while the camera is known to be down answers an error.
- **Stall watchdog restarts.** The app restarted opens it thought were stalled, which turned slow starts into 10 to 17 s. Fixed in the app.
- **UDP, then TCP.** A reader that tries UDP first gets 461 on SETUP and has to retry over TCP. The RTSP restream is TCP only, so readers should ask for TCP from the start.

## How to rerun

Backend side, against a running backend with a camera added:

```bash
export VMS_URL=http://127.0.0.1:8080 VMS_USER=admin VMS_PASSWORD=...
python3 live_start_probe.py <camera-id> 5          # cold: stops the restream, waits 3 s, starts it
WARM=1 python3 live_start_probe.py <camera-id> 5   # warm join: one viewer keeps playing
```

A cold run is only cold if nothing else uses the camera's stream. Turn off recording, motion detection and other viewers for it first.

App side: run the desktop app with info logging (the default) and drop the camera on a tile. Each drop logs its steps from the drop to the first frame:

```
reeframe.livetiming: <camera> +0 ms drop
reeframe.livetiming: <camera> +... ms first frame
```
