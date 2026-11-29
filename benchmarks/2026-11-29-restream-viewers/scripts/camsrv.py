#!/usr/bin/env python3
"""Fake RTSP cameras from pre-encoded files, no live encoding.

Usage: camsrv.py N PORT MAIN.mkv SUB.mkv -> rtsp://127.0.0.1:PORT/high1 /low1 ... /highN /lowN
Each mount is a shared media that plays its file once in real time.
"""
import sys

import gi

gi.require_version("Gst", "1.0")
gi.require_version("GstRtspServer", "1.0")
from gi.repository import GLib, Gst, GstRtspServer

Gst.init(None)
n, port, main, sub = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]


def launch(path):
    return (
        f"( filesrc location={path} ! matroskademux ! h264parse config-interval=-1 "
        f"! rtph264pay name=pay0 pt=96 config-interval=-1 )"
    )


server = GstRtspServer.RTSPServer()
server.set_address("127.0.0.1")
server.set_service(port)
mounts = server.get_mount_points()
for i in range(1, n + 1):
    for name, path in (("high", main), ("low", sub)):
        factory = GstRtspServer.RTSPMediaFactory()
        factory.set_launch(launch(path))
        factory.set_shared(True)
        mounts.add_factory(f"/{name}{i}", factory)
server.attach(None)
print(f"serving {n} cameras on :{port}", flush=True)
GLib.MainLoop().run()
