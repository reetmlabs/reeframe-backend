#!/usr/bin/env bash
# Encode the fake cameras' 12 minute clips of video noise into media/:
# main.mkv 1920x1080 at 4 Mbit/s and sub.mkv 640x360 at 500 kbit/s, 25 fps,
# constant bitrate, a keyframe every 2 s. Needs x264enc (gstreamer1.0-plugins-ugly).
set -eu
cd "$(dirname "$0")/.."
mkdir -p media
enc() {  # enc WIDTH HEIGHT KBPS FILE
  gst-launch-1.0 -q videotestsrc pattern=snow num-buffers=18000 \
    ! "video/x-raw,width=$1,height=$2,framerate=25/1,format=I420" \
    ! x264enc tune=zerolatency speed-preset=ultrafast pass=cbr bitrate="$3" vbv-buf-capacity=1000 key-int-max=50 bframes=0 \
    ! video/x-h264,profile=main ! h264parse ! matroskamux ! filesink location="$4"
}
enc 640 360 500 media/sub.mkv &
SUB=$!
enc 1920 1080 4000 media/main.mkv
wait "$SUB"
