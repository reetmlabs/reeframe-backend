#!/usr/bin/env bash
# Restream-only comparison: main, pr and go2rtc at 1, 3 and 5 viewers per camera,
# one run at a time, 60 s of measurement each.
cd "$(dirname "$0")/.."
mkdir -p logs
for v in 1 3 5; do
  for variant in main pr go2rtc; do
    MODE=restream WATCH=120 MEASURE=60 JOIN=0 scripts/run.sh "$variant" "$v" > "logs/$variant-restream-v$v.log" 2>&1 \
      || echo "$variant v$v failed: $(tail -3 "logs/$variant-restream-v$v.log")"
    echo "$variant v$v: $(tail -1 "logs/$variant-restream-v$v.log")"
  done
done
echo "compare finished"
