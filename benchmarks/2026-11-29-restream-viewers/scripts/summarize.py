#!/usr/bin/env python3
"""Summarize the runs in OUT_DIR (one folder per VARIANT-MODE-vV) as Markdown tables.

Usage: summarize.py OUT_DIR
"""
import glob
import json
import os
import statistics
import sys

CPUS = os.cpu_count()


def load(d):
    server = json.load(open(os.path.join(d, "server.json")))
    conns = dict(l.split() for l in open(os.path.join(d, "camera-conns")))
    viewers = []
    for f in glob.glob(os.path.join(d, "viewers", "*.json")):
        j = json.load(open(f))
        j["name"] = os.path.basename(f)[:-5]
        viewers.append(j)
    main = [x for x in viewers if not x["name"].startswith("join")]
    joins = [x for x in viewers if x["name"].startswith("join")]
    ttff = sorted(x["ttff_connect_s"] for x in main if x["ttff_connect_s"] is not None)
    ttfk = sorted(x["ttfk_connect_s"] for x in main if x.get("ttfk_connect_s") is not None)
    fps = [
        x["frames"] / (x["ended"] - x["started"] - x["ttff_connect_s"])
        for x in main
        if x["ended"] and x["ttff_connect_s"]
    ]
    windows = [(x["started"], x["ended"] + 5) for x in joins if x["ended"]]
    return {
        "cpu": server["cpu_pct"],
        "rss": server["rss_mb_avg"],
        "threads": server["threads"],
        "conns": f"{conns.get('before_viewers')}/{conns.get('end')}",
        "viewers": len(main),
        "no_video": sum(1 for x in main if x["ttff_connect_s"] is None),
        "errors": sum(1 for x in viewers if x["error"]),
        "ttff": (statistics.median(ttff), ttff[-1]) if ttff else None,
        "ttfk": (statistics.median(ttfk), ttfk[-1]) if ttfk else None,
        "fps": (min(fps), statistics.mean(fps)) if fps else None,
        "max_gap": max((x["max_gap_s"] for x in main), default=0),
        "gaps_1s": sum(1 for x in main for g in x["gaps"] if g[1] > 1.0),
        "join_gaps": sum(
            1 for x in main for g in x["gaps"] if g[1] > 0.5 and any(a <= g[0] <= b for a, b in windows)
        ),
        "join_ttff": [x["ttff_connect_s"] for x in joins],
    }


def fmt(pair):
    return f"{pair[0]:.1f} / {pair[1]:.1f} s" if pair else "n/a"


runs = {}
for d in sorted(glob.glob(os.path.join(sys.argv[1], "*-v*"))):
    name = os.path.basename(d)
    rest, v = name.rsplit("-v", 1)
    variant, mode = rest.rsplit("-", 1)
    if os.path.exists(os.path.join(d, "server.json")):
        runs[(mode, int(v), variant)] = load(d)

for mode in sorted({k[0] for k in runs}, reverse=True):
    print(f"\n{mode}\n")
    join = any(runs[k]["join_ttff"] for k in runs if k[0] == mode)
    head = "| viewers/cam | server | CPU % of one core | CPU % of machine | RSS MB | threads | camera conns | first frame p50 / max | first keyframe p50 / max | fps min / avg | max gap | gaps > 1 s |"
    if join:
        head += " gaps during join/leave | join first frame |"
    print(head)
    print("|" + "---|" * (head.count("|") - 1))
    for k in sorted(k for k in runs if k[0] == mode):
        r = runs[k]
        line = (
            f"| {k[1]} | {k[2]} | {r['cpu']:.1f} | {r['cpu'] / CPUS:.1f} | {r['rss']:.0f} | {r['threads']} | {r['conns']} | "
            f"{r['ttff'][0]:.1f} / {r['ttff'][1]:.1f} s | {fmt(r['ttfk'])} | {r['fps'][0]:.1f} / {r['fps'][1]:.1f} | {r['max_gap']:.2f} s | {r['gaps_1s']} |"
        )
        if join:
            line += f" {r['join_gaps']} | {min(r['join_ttff']):.2f} to {max(r['join_ttff']):.2f} s |"
        print(line)
    for k in sorted(k for k in runs if k[0] == mode):
        r = runs[k]
        if r["no_video"] or r["errors"]:
            print(f"note {k}: {r['no_video']} of {r['viewers']} viewers got no video, {r['errors']} errors")
