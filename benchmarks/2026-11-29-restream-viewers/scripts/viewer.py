#!/usr/bin/env python3
"""RTSP viewer over TCP-interleaved transport that measures what it receives.

Usage: viewer.py URL OUT.json
Writes OUT.json every 2 s and on SIGTERM: time to the first frame and to the
first H.264 keyframe (from connect and from PLAY), frame count, and every gap
longer than 0.5 s between frame ends (RTP marker bit on the video channel).
Sends GET_PARAMETER every 20 s.
"""
import json
import signal
import socket
import sys
import time

url, out = sys.argv[1], sys.argv[2]
host_port = url.split("//", 1)[1].split("/", 1)[0]
host, port = host_port.rsplit(":", 1)

state = {
    "url": url,
    "started": time.time(),
    "ttff_connect_s": None,
    "ttff_play_s": None,
    "ttfk_connect_s": None,
    "frames": 0,
    "bytes": 0,
    "gaps": [],
    "max_gap_s": 0.0,
    "last_frame": None,
    "error": None,
    "ended": None,
}


def dump():
    with open(out + ".tmp", "w") as f:
        json.dump(state, f)
    import os

    os.replace(out + ".tmp", out)


stop = False


def on_term(*_):
    global stop
    stop = True


signal.signal(signal.SIGTERM, on_term)
signal.signal(signal.SIGINT, on_term)

buf = bytearray()


def recv_more(sock):
    data = sock.recv(256 * 1024)
    if not data:
        raise EOFError("closed")
    state["bytes"] += len(data)
    buf.extend(data)


def read_response(sock):
    while True:
        # Skip interleaved packets that arrive before the response.
        while len(buf) >= 4 and buf[0] == 0x24:
            size = int.from_bytes(buf[2:4], "big")
            if len(buf) < 4 + size:
                break
            del buf[: 4 + size]
        end = buf.find(b"\r\n\r\n")
        if end >= 0 and buf[:4] == b"RTSP":
            head = bytes(buf[:end]).decode()
            length = 0
            for line in head.split("\r\n"):
                if line.lower().startswith("content-length:"):
                    length = int(line.split(":", 1)[1])
            if len(buf) >= end + 4 + length:
                body = bytes(buf[end + 4 : end + 4 + length]).decode()
                del buf[: end + 4 + length]
                return head, body
        recv_more(sock)


def is_keyframe_packet(rtp):
    """True if an H.264 RTP packet carries an IDR slice or an SPS."""
    start = 12 + 4 * (rtp[0] & 0x0F)
    if rtp[0] & 0x10 and len(rtp) >= start + 4:
        start += 4 + 4 * int.from_bytes(rtp[start + 2 : start + 4], "big")
    if len(rtp) <= start + 1:
        return False
    nal = rtp[start] & 0x1F
    if nal == 28:  # FU-A: the type of the fragmented NAL unit
        nal = rtp[start + 1] & 0x1F
    elif nal == 24:  # STAP-A: the first aggregated NAL unit
        nal = rtp[start + 3] & 0x1F if len(rtp) > start + 3 else 0
    return nal in (5, 7)


t0 = time.monotonic()
try:
    sock = socket.create_connection((host, int(port)), timeout=30)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256 * 1024)
    cseq = 1
    sock.sendall(f"DESCRIBE {url} RTSP/1.0\r\nCSeq: {cseq}\r\nAccept: application/sdp\r\n\r\n".encode())
    head, sdp = read_response(sock)
    # The first a=control in the video section; it may be relative or absolute.
    control, in_video = "stream=0", False
    for line in sdp.split("\r\n"):
        if line.startswith("m="):
            in_video = line.startswith("m=video")
        elif in_video and line.startswith("a=control:"):
            control = line.split(":", 1)[1]
            break
    track = control if control.startswith("rtsp://") else f"{url}/{control}"
    cseq += 1
    sock.sendall(
        f"SETUP {track} RTSP/1.0\r\nCSeq: {cseq}\r\n"
        f"Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n".encode()
    )
    head, _ = read_response(sock)
    session = [l for l in head.split("\r\n") if l.lower().startswith("session:")][0].split(":", 1)[1].split(";")[0].strip()
    cseq += 1
    sock.sendall(f"PLAY {url} RTSP/1.0\r\nCSeq: {cseq}\r\nSession: {session}\r\n\r\n".encode())
    t_play = time.monotonic()
    sock.settimeout(1.0)
    last_dump = last_keepalive = time.monotonic()
    last_frame = None
    frame_is_key = False
    while not stop:
        try:
            recv_more(sock)
        except socket.timeout:
            pass
        now = time.monotonic()
        while len(buf) >= 4:
            if buf[0] == 0x24:
                size = int.from_bytes(buf[2:4], "big")
                if len(buf) < 4 + size:
                    break
                channel = buf[1]
                if channel == 0 and size > 12 and state["ttfk_connect_s"] is None:
                    frame_is_key |= is_keyframe_packet(buf[4 : 4 + size])
                if channel == 0 and size >= 12 and buf[5] & 0x80:
                    if frame_is_key and state["ttfk_connect_s"] is None:
                        state["ttfk_connect_s"] = round(now - t0, 3)
                    frame_is_key = False
                    if last_frame is None:
                        state["ttff_connect_s"] = round(now - t0, 3)
                        state["ttff_play_s"] = round(now - t_play, 3)
                    else:
                        gap = now - last_frame
                        if gap > state["max_gap_s"]:
                            state["max_gap_s"] = round(gap, 3)
                        if gap > 0.5:
                            state["gaps"].append([round(time.time() - gap, 2), round(gap, 3)])
                    last_frame = now
                    state["frames"] += 1
                    state["last_frame"] = time.time()
                del buf[: 4 + size]
            elif buf[:4] == b"RTSP":
                end = buf.find(b"\r\n\r\n")
                if end < 0:
                    break
                head = bytes(buf[:end]).decode(errors="replace")
                length = 0
                for line in head.split("\r\n"):
                    if line.lower().startswith("content-length:"):
                        length = int(line.split(":", 1)[1])
                if len(buf) < end + 4 + length:
                    break
                del buf[: end + 4 + length]
            else:
                raise ValueError(f"lost framing: {bytes(buf[:8])!r}")
        if now - last_keepalive > 20:
            cseq += 1
            sock.sendall(f"GET_PARAMETER {url} RTSP/1.0\r\nCSeq: {cseq}\r\nSession: {session}\r\n\r\n".encode())
            last_keepalive = now
        if now - last_dump > 2:
            dump()
            last_dump = now
except Exception as e:  # noqa: BLE001
    state["error"] = f"{type(e).__name__}: {e}"
state["ended"] = time.time()
dump()
