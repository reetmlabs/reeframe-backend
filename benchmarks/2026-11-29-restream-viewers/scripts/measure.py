#!/usr/bin/env python3
"""Sample one process from /proc over a window.

Usage: measure.py PID WINDOW_SECS OUT.json

CPU is utime+stime as a share of one core (100 % = one core busy). Context
switches are summed over all threads (voluntary + involuntary). Threads are
grouped by name with digits and hex ids folded, so 16 cameras' "queue12:src"
style threads land in one row.
"""
import json
import os
import re
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")


def stat_fields(path):
    with open(path) as f:
        data = f.read()
    # comm may contain spaces and parens; it ends at the last ')'.
    end = data.rindex(")")
    comm = data[data.index("(") + 1 : end]
    rest = data[end + 2 :].split()
    # rest[0] is field 3 (state); utime/stime are fields 14/15.
    return comm, rest[0], int(rest[11]), int(rest[12])


def status_fields(path):
    out = {}
    with open(path) as f:
        for line in f:
            key, _, val = line.partition(":")
            if key in ("VmRSS", "Threads", "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches"):
                out[key] = int(val.split()[0])
    return out


def snapshot(pid):
    _, _, ut, st = stat_fields(f"/proc/{pid}/stat")
    tasks = {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            comm, _, tut, tst = stat_fields(f"/proc/{pid}/task/{tid}/stat")
            s = status_fields(f"/proc/{pid}/task/{tid}/status")
        except (FileNotFoundError, ProcessLookupError):
            continue
        tasks[tid] = (comm, tut + tst, s["voluntary_ctxt_switches"], s["nonvoluntary_ctxt_switches"])
    return time.monotonic(), ut, st, tasks


def group_name(comm):
    comm = re.sub(r"[0-9a-f]{8,}", "#", comm)
    return re.sub(r"\d+", "#", comm)


def main():
    pid, window, out = int(sys.argv[1]), float(sys.argv[2]), sys.argv[3]
    t0, ut0, st0, tasks0 = snapshot(pid)
    rss, threads = [], []
    deadline = t0 + window
    while time.monotonic() < deadline:
        s = status_fields(f"/proc/{pid}/status")
        rss.append(s["VmRSS"])
        threads.append(s["Threads"])
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
    t1, ut1, st1, tasks1 = snapshot(pid)
    dt = t1 - t0

    groups = {}
    vol = invol = 0
    for tid, (comm, cpu1, v1, n1) in tasks1.items():
        _, cpu0, v0, n0 = tasks0.get(tid, (comm, 0, 0, 0))
        g = groups.setdefault(group_name(comm), {"threads": 0, "cpu_pct": 0.0, "cswch_per_s": 0.0})
        g["threads"] += 1
        g["cpu_pct"] += (cpu1 - cpu0) * 100 / TICK / dt
        g["cswch_per_s"] += (v1 - v0 + n1 - n0) / dt
        vol += v1 - v0
        invol += n1 - n0

    result = {
        "window_s": round(dt, 1),
        "cpu_pct": round((ut1 + st1 - ut0 - st0) * 100 / TICK / dt, 1),
        "cpu_user_pct": round((ut1 - ut0) * 100 / TICK / dt, 1),
        "cpu_sys_pct": round((st1 - st0) * 100 / TICK / dt, 1),
        "rss_mb_avg": round(sum(rss) / len(rss) / 1024, 1),
        "rss_mb_max": round(max(rss) / 1024, 1),
        "rss_mb_first": round(rss[0] / 1024, 1),
        "rss_mb_last": round(rss[-1] / 1024, 1),
        "threads": threads[-1],
        "threads_max": max(threads),
        "cswch_per_s": round((vol + invol) / dt),
        "cswch_vol_per_s": round(vol / dt),
        "cswch_invol_per_s": round(invol / dt),
        "thread_groups": {
            k: {kk: round(vv, 1) for kk, vv in v.items()}
            for k, v in sorted(groups.items(), key=lambda kv: -kv[1]["cpu_pct"])
        },
    }
    with open(out, "w") as f:
        json.dump(result, f, indent=1)
    print(json.dumps({k: v for k, v in result.items() if k != "thread_groups"}))


if __name__ == "__main__":
    main()
