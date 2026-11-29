# Restream viewers: shared media, one media per viewer, and go2rtc

This measures what several RTSP restream viewers per camera cost the daemon. It compares:

- `main`: the daemon from main, where the viewers of a camera share one RTSP media.
- `pr`: main with #111 merged in, where every viewer gets its own media.
- `go2rtc`: go2rtc 1.9.15, which gives every viewer its own consumer on one shared camera connection.

Both daemons were built from main at 9a8b7a8. `pr` is 9a8b7a8 with #111 (e3c0b0c) merged in. go2rtc is only a reference point here and is not part of the product.

## Machine

- Intel Core i7-10750H, 6 cores and 12 threads, 31 GB RAM
- Ubuntu 24.04.3 LTS, kernel 7.0, `powersave` CPU governor, no pinned load
- GStreamer 1.24.2 with gst-libav 1.24.2, Rust 1.100, release builds

"CPU % of one core" is user plus system time of the server process, as `top` shows it, where 100 % is one busy core. "CPU % of machine" is the same divided by 12. With the `powersave` governor and an otherwise idle machine the clock stays low, so absolute CPU numbers come out higher than on a busy or pinned machine. Compare the rows with each other, not with numbers from other setups.

## Setup

- 16 fake cameras from `camsrv.py`. Each serves a main stream (1920x1080, 4 Mbit/s) and a sub stream (640x360, 500 kbit/s), both H.264 at 25 fps, constant bitrate, a keyframe every 2 s. The streams are video noise, pre-encoded once by `make-media.sh` and played from files, so the cameras don't encode live and don't compete with the server for CPU.
- The server restreams each camera's main stream. The daemon gets the 16 cameras through its API and `POST /cameras/{id}/restream/start?quality=main`. go2rtc gets all 32 streams in its config, with the 16 main streams preloaded so it holds one camera connection each, as the daemon does once a restream is started.
- `viewer.py` is a small RTSP client over TCP-interleaved transport. It records the time from connecting to the first complete frame and to the first H.264 keyframe, counts frames, and logs every gap over 0.5 s between frames. The daemon starts every viewer on a keyframe. go2rtc starts each viewer at the current frame and the decoder waits for the next keyframe, so the keyframe column is the one to compare.
- All viewers of a run connect at once, 60 s after the server is configured. The server is measured with `measure.py` from 45 s after the viewers connect. Camera connections are counted with `ss` before the viewers connect and at the end.
- Runs go one at a time, and `run.sh` waits while another build, test or media process runs on the machine.

## Restream only: main, pr and go2rtc

The daemon only restreams here: no recording, ring buffer or motion detection. Viewers watch for 120 s, and the server is measured for 60 s.

| viewers/cam | server | CPU % of one core | CPU % of machine | RSS MB | threads | camera conns | first frame p50 / max | first keyframe p50 / max | fps min / avg | max gap | gaps > 1 s |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | go2rtc | 15.5 | 1.3 | 41 | 17 | 16 | 0.0 / 0.0 s | 0.8 / 0.8 s | 25.0 / 25.0 | 0.04 s | 0 |
| 1 | main | 39.9 | 3.3 | 68 | 215 | 16 | 1.9 / 3.8 s | 1.9 / 3.8 s | 25.0 / 25.1 | 0.04 s | 0 |
| 1 | pr | 39.2 | 3.3 | 67 | 215 | 16 | 1.9 / 3.9 s | 1.9 / 3.9 s | 25.0 / 25.1 | 0.04 s | 0 |
| 3 | go2rtc | 19.7 | 1.6 | 65 | 17 | 16 | 0.0 / 0.1 s | 0.7 / 0.8 s | 25.0 / 25.0 | 0.05 s | 0 |
| 3 | main | 58.5 | 4.9 | 68 | 215 | 16 | 3.8 / 3.9 s | 3.9 / 5.8 s | 25.0 / 25.0 | 0.05 s | 0 |
| 3 | pr | 93.8 | 7.8 | 122 | 375 | 16 | 11.8 / 11.9 s | 11.8 / 11.9 s | 25.0 / 26.0 | 0.07 s | 0 |
| 5 | go2rtc | 24.8 | 2.1 | 88 | 17 | 16 | 0.0 / 0.1 s | 0.6 / 0.8 s | 25.0 / 25.0 | 0.10 s | 0 |
| 5 | main | 80.2 | 6.7 | 72 | 215 | 16 | 3.7 / 3.9 s | 3.7 / 5.6 s | 25.0 / 25.2 | 0.08 s | 0 |
| 5 | pr | 160.0 | 13.3 | 194 | 535 | 16 | 20.8 / 21.8 s | 20.8 / 21.8 s | 25.0 / 27.5 | 0.09 s | 0 |

What it shows:

- Every server kept one connection per camera and gave every viewer 25 fps, with no gap over 0.1 s.
- Each extra viewer costs go2rtc about 0.15 % of a core, main about 0.6 % and pr about 1.9 %. go2rtc's whole process stays at 17 threads. The daemon has 215 threads for 16 cameras on main, and pr adds 5 per extra viewer.
- With one viewer per camera the daemon uses about 2.5 times go2rtc's CPU, and main and pr are the same.
- On main, viewers that join a media that is already playing start mid-GOP and wait up to one keyframe interval more for a keyframe. That's the difference between the two first-frame columns at 3 and 5 viewers.
- On pr, every viewer's DESCRIBE waits for a keyframe while it holds one of the 4 RTSP client threads, so viewers connecting at once go through in rounds about 2 s apart. At 5 viewers per camera the last one gets its first frame after 22 s. Those viewers also received about 20 s more video than real time, which is the video queued while they waited. That suggests they start that far behind live, but this benchmark doesn't measure latency directly.

## Restream only, after the keyframe cache

#111 then started every new viewer from the frames since the camera's last keyframe, and parsed H.264 and H.265 once per camera, so each viewer's media is only an `appsrc` and a payloader. This is the same comparison, rerun with main at 12bdbe7 and #111 at 977a161. main's run at 1 viewer per camera was repeated because the machine suspended during the first one.

| viewers/cam | server | CPU % of one core | CPU % of machine | RSS MB | threads | camera conns | first keyframe p50 / max | fps min / avg | max gap | gaps > 1 s |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | go2rtc | 14.5 | 1.2 | 41 | 17 | 16 | 0.8 / 0.8 s | 25.0 / 25.0 | 0.04 s | 0 |
| 1 | main | 40.3 | 3.4 | 69 | 215 | 16 | 1.9 / 3.9 s | 25.0 / 25.1 | 0.04 s | 0 |
| 1 | pr | 39.5 | 3.3 | 86 | 215 | 16 | 0.0 / 0.0 s | 25.0 / 25.0 | 0.06 s | 0 |
| 3 | go2rtc | 20.3 | 1.7 | 65 | 18 | 16 | 0.7 / 0.8 s | 25.0 / 25.0 | 0.05 s | 0 |
| 3 | main | 55.4 | 4.6 | 74 | 215 | 16 | 3.8 / 5.8 s | 25.0 / 25.3 | 0.05 s | 0 |
| 3 | pr | 68.4 | 5.7 | 92 | 375 | 16 | 0.0 / 0.1 s | 25.0 / 25.0 | 0.06 s | 0 |
| 5 | go2rtc | 24.1 | 2.0 | 88 | 18 | 16 | 0.6 / 0.8 s | 25.0 / 25.0 | 0.09 s | 0 |
| 5 | main | 69.5 | 5.8 | 75 | 215 | 16 | 3.9 / 5.7 s | 25.0 / 25.3 | 0.08 s | 0 |
| 5 | pr | 98.8 | 8.2 | 100 | 535 | 16 | 0.1 / 0.2 s | 25.0 / 25.0 | 0.07 s | 0 |

- New viewers on pr get a keyframe within 0.2 s, even with 80 connecting at once, and start at live: average fps is exactly 25, with no burst of queued video.
- An extra viewer costs about 0.9 % of a core on pr, down from 1.9 % before the cache. main costs about 0.46 % and go2rtc about 0.15 %. The extra viewer cost on pr stays at 5 threads: 4 come with every gst-rtsp-server media, and the fifth is the viewer's `appsrc`.
- pr's RSS is about 17 MB higher at 16 cameras, mostly from the cached frames.
- main measured lower here than in the first comparison (69.5 % against 80.2 % at 5 viewers per camera). The two runs differ in their main revision and in run-to-run variance.

## Full pipeline: main and pr

The same cameras, with each camera also recording, keeping a ring buffer (an `extract_clip` pipeline) and running keyframe motion detection on its sub stream, so each camera holds two connections. Viewers watch for 300 s, and the daemon is measured for 240 s. A viewer meanwhile joins cameras 1 to 4 in turn for 15 s each, and "join first frame" is its time to the first frame.

| viewers/cam | branch | CPU % of one core | CPU % of machine | RSS MB | threads | camera conns | first frame p50 / max | fps min / avg | max gap | gaps > 1 s | gaps during join/leave | join first frame |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | main | 53.2 | 4.4 | 457 | 391 | 32 | 3.3 / 4.3 s | 25.0 / 25.1 | 0.05 s | 0 | 0 | 0.00 to 0.04 s |
| 1 | pr | 52.7 | 4.4 | 457 | 391 | 32 | 2.3 / 4.2 s | 25.0 / 25.1 | 0.04 s | 0 | 0 | 1.18 to 1.25 s |
| 3 | main | 65.1 | 5.4 | 459 | 391 | 32 | 4.3 / 4.4 s | 25.0 / 25.1 | 0.05 s | 0 | 0 | 0.02 to 0.03 s |
| 3 | pr | 103.4 | 8.6 | 495 | 551 | 32 | 10.3 / 12.4 s | 25.0 / 25.4 | 0.05 s | 0 | 0 | 1.49 to 1.51 s |
| 5 | main | 85.8 | 7.1 | 466 | 391 | 32 | 6.2 / 6.5 s | 25.0 / 25.1 | 0.08 s | 0 | 0 | 0.00 to 0.03 s |
| 5 | pr | 164.1 | 13.7 | 542 | 711 | 32 | 16.3 / 18.5 s | 25.0 / 25.7 | 0.09 s | 0 | 0 | 1.46 to 1.47 s |

These runs came before the keyframe column was added to the viewer, so they only have the time to the first frame. A viewer that joins on main gets its first frame at once because it joins the running shared media mid-GOP. On pr the joining viewer gets its own media and starts on the next keyframe.

## Reproducing

The scripts are in `scripts/`. They write `bin/`, `media/`, `src/`, `out/` and `logs/` next to it, and git ignores all of those. Beyond the build dependencies in the main README, they need `jq`, `curl`, `ss`, x264enc (gstreamer1.0-plugins-ugly, for the media only) and a Python with GStreamer's RTSP server bindings (`python3-gi` and `gir1.2-gst-rtsp-server-1.0`; set `PYTHON` if it isn't `/usr/bin/python3`).

```bash
cd benchmarks/2026-11-29-restream-viewers
MAIN_REV=9a8b7a8 PR_REV=e3c0b0c scripts/build.sh   # first comparison; 12bdbe7 and 977a161 for the rerun
scripts/make-media.sh                              # media/main.mkv, media/sub.mkv, about 5 minutes
scripts/compare.sh                                 # restream only, 9 runs, about 30 minutes
scripts/full.sh                                    # full pipeline, 6 runs, about 40 minutes
/usr/bin/python3 scripts/summarize.py out          # the tables above
```

- `run.sh VARIANT V` runs one configuration. `MODE`, `WATCH`, `MEASURE` and `JOIN` select restream only or the full pipeline, the watch time, the measured window, and the viewer that joins and leaves.
- The server listens on 127.0.0.1 ports 28080 (API), 28554 (daemon RTSP) or 28555 (go2rtc RTSP), and the cameras on 28556, so a daemon on the default ports isn't disturbed.
- `run.sh` stops everything it started by PID, and the camera server by its process group. A full pipeline run writes about 3 GB of recordings and deletes them at the end.
