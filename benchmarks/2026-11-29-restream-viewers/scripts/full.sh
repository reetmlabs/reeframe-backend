#!/usr/bin/env bash
# Full pipeline: main and pr with recording, ring buffer and keyframe motion,
# 1, 3 and 5 viewers per camera, 300 s each, with a viewer joining and leaving.
cd "$(dirname "$0")/.."
mkdir -p logs
for v in 1 3 5; do
  for variant in main pr; do
    MODE=full WATCH=300 JOIN=1 scripts/run.sh "$variant" "$v" > "logs/$variant-full-v$v.log" 2>&1 \
      || echo "$variant v$v failed: $(tail -3 "logs/$variant-full-v$v.log")"
    echo "$variant v$v: $(tail -1 "logs/$variant-full-v$v.log")"
  done
done
