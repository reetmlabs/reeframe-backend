#!/usr/bin/env bash
# One benchmark configuration: N fake cameras, a restream of each main stream,
# and V viewers per camera that connect at once.
#
# Usage: run.sh VARIANT V
#   VARIANT  main | pr      vms-daemon built from that tree (bin/vms-daemon-VARIANT)
#            go2rtc         bin/go2rtc
# Environment:
#   MODE=full      daemon also records, keeps a ring buffer and runs keyframe motion
#   MODE=restream  daemon only restreams (go2rtc runs are always this)
#   WATCH          seconds the viewers watch (default 300)
#   MEASURE        seconds the process is measured, starting 45 s after the
#                  viewers connect (default WATCH - 60)
#   JOIN=1         a viewer joins cameras 1 to 4 in turn for 15 s each
set -u
VARIANT=${1:?variant}; V=${2:?viewers per camera}
N=${N:-16}
MODE=${MODE:-full}; [ "$VARIANT" = go2rtc ] && MODE=restream
WATCH=${WATCH:-300}
MEASURE=${MEASURE:-$((WATCH - 60))}
JOIN=${JOIN:-1}
B=$(cd "$(dirname "$0")/.." && pwd)
S=$B/scripts
O=$B/out/$VARIANT-$MODE-v$V
API=http://127.0.0.1:28080
PY=${PYTHON:-/usr/bin/python3}
rm -rf "$O"; mkdir -p "$O/rec" "$O/viewers"
log() { echo "$(date +%T) $*" | tee -a "$O/events.log"; }

free_gb=$(df --output=avail -BG / | tail -1 | tr -dc 0-9)
[ "$free_gb" -ge 30 ] || { echo "only ${free_gb} GB free, aborting"; exit 1; }

# Wait while another heavy build, test or media process runs. Matches process
# names only, so a command line that merely mentions one does not count.
busy() {
  ps -eo pid=,comm= | awk -v me=$$ '$1 != me' \
    | grep -E " (cargo|rustc|cc1|cc1plus|ld|gst-launch-1.0|docker|docker-compose|buildkitd|vms-daemon.*|go2rtc.*|mediamtx|ffmpeg|vms_[a-z]+-[0-9a-f]+)$"
}
while b=$(busy); [ -n "$b" ]; do echo "$(date +%T) waiting for: $(echo "$b" | head -3)"; sleep 30; done

VIEWER_PIDS=()
stop_pid() {  # SIGTERM, SIGKILL after 15 s
  kill "$1" 2>/dev/null || return 0
  for _ in $(seq 1 30); do kill -0 "$1" 2>/dev/null || return 0; sleep 0.5; done
  kill -9 "$1" 2>/dev/null
}
cleanup() {
  for p in "${VIEWER_PIDS[@]}"; do kill "$p" 2>/dev/null; done
  sleep 2
  for p in "${VIEWER_PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done
  [ -n "${D:-}" ] && stop_pid "$D"
  [ -n "${CAMS:-}" ] && kill -9 -- -"$CAMS" 2>/dev/null
  rm -rf "$O/rec"
}
trap cleanup EXIT

# The camera server gets its own process group, stopped as a whole.
setsid $PY "$S/camsrv.py" "$N" 28556 "$B/media/main.mkv" "$B/media/sub.mkv" > "$O/cams.log" 2>&1 &
CAMS=$!
sleep 2
CAMS=$(ps -o pgid= -p "$(pgrep -P "$CAMS" -x python3 || echo "$CAMS")" | tr -d ' ')
echo "$CAMS" > "$O/cams.pgid"

URLS=()
if [ "$VARIANT" = go2rtc ]; then
  {
    echo 'log: {level: warn}'
    echo 'api: {listen: "127.0.0.1:21984"}'
    echo 'rtsp: {listen: "127.0.0.1:28555"}'
    echo 'webrtc: {listen: ""}'
    echo 'srtp: {listen: ""}'
    echo 'rtmp: {listen: ""}'
    echo 'streams:'
    for i in $(seq 1 "$N"); do
      echo "  cam$i: rtsp://127.0.0.1:28556/high$i"
      echo "  cam${i}_sub: rtsp://127.0.0.1:28556/low$i"
    done
    # Hold the main streams' camera connections, as the daemon does once a
    # restream is started.
    echo 'preload:'
    for i in $(seq 1 "$N"); do echo "  cam$i: video"; done
  } > "$O/go2rtc.yaml"
  "$B/bin/go2rtc" -config "$O/go2rtc.yaml" > "$O/go2rtc.log" 2>&1 &
  D=$!; echo "$D" > "$O/server.pid"
  until curl -sf http://127.0.0.1:21984/api/streams > /dev/null; do kill -0 "$D" || exit 1; sleep 0.5; done
  log "go2rtc pid $D up"
  for i in $(seq 1 "$N"); do URLS+=("rtsp://127.0.0.1:28555/cam$i"); done
else
  VMS_ENCRYPTION_KEY=$(openssl rand -base64 32) \
  VMS_AUTH__JWT_SECRET=$(openssl rand -base64 32) \
  VMS_DATABASE__URL="sqlite://$O/bench.db?mode=rwc" \
  VMS_MEDIA__RECORDING_DIR="$O/rec" \
  VMS_RECORDINGS__RETENTION_DISK_THRESHOLD_PERCENT=0 \
  VMS_API__BIND=127.0.0.1:28080 \
  VMS_RTSP__BIND=127.0.0.1:28554 \
  VMS_IDENTITY__PATH="$O/site_identity.json" \
  RUST_LOG=warn,vms_media=info "$B/bin/vms-daemon-$VARIANT" > "$O/daemon.log" 2>&1 &
  D=$!; echo "$D" > "$O/server.pid"
  until curl -sf "$API/health" > /dev/null; do kill -0 "$D" || exit 1; sleep 0.5; done
  log "daemon $VARIANT pid $D up"

  api() { curl -sf -X "$1" "$API$2" -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' ${3:+-d "$3"}; }
  curl -sf -X POST "$API/auth/setup" -H 'content-type: application/json' -d '{"username":"bench","password":"benchbench"}' > /dev/null
  TOKEN=$(curl -sf -X POST "$API/auth/login" -H 'content-type: application/json' \
    -d '{"username":"bench","password":"benchbench"}' | jq -r .access_token)

  IDS=()
  for i in $(seq 1 "$N"); do
    IDS+=("$(api POST /cameras "{\"name\":\"cam$i\",\"rtsp_url\":\"rtsp://127.0.0.1:28556/high$i\",\"sub_rtsp_url\":\"rtsp://127.0.0.1:28556/low$i\"}" | jq -r .id)")
  done
  if [ "$MODE" = full ]; then
    for id in "${IDS[@]}"; do api POST "/cameras/$id/recording/start" > /dev/null || log "recording start failed $id"; done
    for id in "${IDS[@]}"; do
      p=$(api POST /pipelines "{\"name\":\"clip-$id\"}" | jq -r .id)
      root=$(api POST "/pipelines/$p/nodes" '{"node_type":"trigger_root","trigger":{"config":{"trigger_type":"manual","parameter_schema":null},"enabled":true}}' | jq -r .id)
      clip=$(api POST "/pipelines/$p/nodes" "{\"node_type\":\"action\",\"action_config\":{\"action_type\":\"extract_clip\",\"camera_id\":\"$id\",\"pre_event_secs\":10,\"post_event_secs\":10,\"format\":\"mp4\"}}" | jq -r .id)
      api POST "/pipelines/$p/edges" "{\"from_node_id\":\"$root\",\"to_node_id\":\"$clip\"}" > /dev/null
      api POST "/pipelines/$p/enable" > /dev/null || log "pipeline enable failed: $(api GET /pipelines/$p/validation)"
      api PATCH "/cameras/$id" '{"motion_detection_enabled":true}' > /dev/null || log "motion enable failed $id"
    done
  fi
  for id in "${IDS[@]}"; do
    URLS+=("$(api POST "/cameras/$id/restream/start?quality=main" | jq -r .restream_url)")
  done
fi
printf '%s\n' "${URLS[@]}" > "$O/urls"
log "configured $N cameras ($MODE), warm-up 60 s"
sleep 60
conns() { ss -tnp 2>/dev/null | grep "pid=$D," | grep -c " 127.0.0.1:28556 "; }
echo "before_viewers $(conns)" >> "$O/camera-conns"

log "starting $((N * V)) viewers"
for i in $(seq 1 "$N"); do
  for v in $(seq 1 "$V"); do
    $PY "$S/viewer.py" "${URLS[$((i-1))]}" "$O/viewers/cam$i-v$v.json" &
    VIEWER_PIDS+=($!)
  done
done
START=$(date +%s)
sleep 45
log "measuring for $MEASURE s"
$PY "$S/measure.py" "$D" "$MEASURE" "$O/server.json" > /dev/null &
M=$!

if [ "$JOIN" = 1 ]; then
  for k in $(seq 1 $(( N < 4 ? N : 4 ))); do
    sleep 15
    $PY "$S/viewer.py" "${URLS[$((k-1))]}" "$O/viewers/join-cam$k.json" &
    J=$!; VIEWER_PIDS+=($J)
    log "join cam$k pid $J"
    sleep 15
    echo "during_join_cam$k $(conns)" >> "$O/camera-conns"
    kill "$J"; log "leave cam$k pid $J"
  done
fi
wait "$M"
now=$(date +%s); [ $((START + WATCH - now)) -gt 0 ] && sleep $((START + WATCH - now))
echo "end $(conns)" >> "$O/camera-conns"
log "stopping viewers"
for p in "${VIEWER_PIDS[@]}"; do kill "$p" 2>/dev/null; done
sleep 3
for f in "$O"/daemon.log "$O"/go2rtc.log; do [ -f "$f" ] && grep -ciE "error|warn" "$f" > "$O/server.warncount"; done
log "done"
