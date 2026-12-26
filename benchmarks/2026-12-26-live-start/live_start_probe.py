#!/usr/bin/env python3
"""Times a live start: restream start reply, DESCRIBE 200, first video packet
and first keyframe at an RTSP reader, in seconds from the start request.

    VMS_PASSWORD=... python3 live_start_probe.py CAMERA_ID [RUNS]

VMS_URL (default http://127.0.0.1:8080) and VMS_USER (default admin) pick the
backend and user. Each run stops the restream and waits 3 s first, so the
stream closes unless something else uses it. WARM=1 instead keeps one viewer
playing and times new viewers joining it. Prints one JSON line per run.
"""
import hashlib, json, os, re, secrets, socket, struct, sys, threading, time, urllib.request

API = os.environ.get("VMS_URL", "http://127.0.0.1:8080").rstrip("/")
CAM = sys.argv[1]
RUNS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
WARM = os.environ.get("WARM") == "1"


def http(method, path, token=None, body=None):
    req = urllib.request.Request(API + path, method=method,
                                 data=None if body is None else json.dumps(body).encode())
    req.add_header("content-type", "application/json")
    if token:
        req.add_header("authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            data = r.read()
            return r.status, (json.loads(data) if data else None)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:200]


class Rtsp:
    def __init__(self, url, user, pw):
        m = re.match(r"rtsp://([^:/]+):(\d+)(/.*)", url)
        self.sock = socket.create_connection((m.group(1), int(m.group(2))), timeout=10)
        self.user, self.pw = user, pw
        self.buf, self.cseq, self.chal, self.session = b"", 0, None, None

    def auth(self, method, uri):
        if not self.chal:
            return None
        realm, nonce = self.chal["realm"], self.chal["nonce"]
        h = lambda s: hashlib.md5(s.encode()).hexdigest()
        ha1, ha2, cnonce = h(f"{self.user}:{realm}:{self.pw}"), h(f"{method}:{uri}"), secrets.token_hex(8)
        resp = h(f"{ha1}:{nonce}:00000001:{cnonce}:auth:{ha2}")
        return (f'Digest username="{self.user}", realm="{realm}", nonce="{nonce}", uri="{uri}", '
                f'algorithm=MD5, qop=auth, nc=00000001, cnonce="{cnonce}", response="{resp}"')

    def read_reply(self):
        while b"\r\n\r\n" not in self.buf:
            self.buf += self.sock.recv(65536)
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        lines = head.decode().split("\r\n")
        hdrs = {}
        for l in lines[1:]:
            k, v = l.split(":", 1)
            hdrs.setdefault(k.strip().lower(), []).append(v.strip())
        n = int(hdrs.get("content-length", ["0"])[0])
        while len(self.buf) < n:
            self.buf += self.sock.recv(65536)
        body, self.buf = self.buf[:n], self.buf[n:]
        return int(lines[0].split()[1]), hdrs, body

    def request(self, method, uri, extra=None):
        for _ in range(2):
            self.cseq += 1
            lines = [f"{method} {uri} RTSP/1.0", f"CSeq: {self.cseq}"]
            a = self.auth(method, uri)
            if a:
                lines.append("Authorization: " + a)
            if self.session:
                lines.append("Session: " + self.session)
            lines += extra or []
            self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            status, hdrs, body = self.read_reply()
            if status == 401:
                for c in hdrs.get("www-authenticate", []):
                    if "MD5" in c:
                        self.chal = dict(re.findall(r'(\w+)="([^"]*)"', c))
                continue
            return status, hdrs, body
        return status, hdrs, body

    def play(self, url, sdp):
        """SETUP every track over TCP, PLAY; returns the video channel."""
        video = [l for l in sdp.split("m=")[1:] if l.startswith("video")]
        vcontrol = re.search(r"a=control:(\S+)", video[0]).group(1)
        ch, vchan = 0, None
        for c in re.findall(r"a=control:(\S+)", sdp):
            turl = c if c.startswith("rtsp://") else url.rstrip("/") + "/" + c
            st, hdrs, _ = self.request("SETUP", turl, [f"Transport: RTP/AVP/TCP;unicast;interleaved={ch}-{ch+1}"])
            if "session" in hdrs:
                self.session = hdrs["session"][0].split(";")[0]
            if c == vcontrol:
                vchan = ch
            ch += 2
        self.request("PLAY", url, ["Range: npt=0.000-"])
        return vchan


def is_key(p, codec):
    if codec == "H264":
        t = p[0] & 0x1F
        if t == 28:
            return p[1] & 0x80 and (p[1] & 0x1F) in (5, 7)
        if t == 24:
            return (p[3] & 0x1F) in (5, 7)
        return t in (5, 7)
    t = (p[0] >> 1) & 0x3F
    if t == 49:
        return p[2] & 0x80 and 16 <= (p[2] & 0x3F) <= 21
    if t == 48:
        return ((p[4] >> 1) & 0x3F) in (*range(16, 22), 32, 33, 34)
    return t in (*range(16, 22), 32, 33, 34)


def run(token, creds):
    if not WARM:
        http("POST", f"/cameras/{CAM}/restream/stop", token)
        time.sleep(3)
    t0 = time.monotonic()
    st, body = http("POST", f"/cameras/{CAM}/restream/start", token)
    t_reply = time.monotonic() - t0
    if st != 200:
        return {"error": f"start {st} {body}", "after": round(t_reply, 3)}
    url = body["restream_url"]
    tries = 0
    while True:
        r = Rtsp(url, creds.get("username", ""), creds.get("password", ""))
        st, _, sdp = r.request("DESCRIBE", url, ["Accept: application/sdp"])
        tries += 1
        if st == 200:
            break
        r.sock.close()
        if time.monotonic() - t0 > 30:
            return {"error": f"DESCRIBE {st} for 30 s"}
        time.sleep(0.05)
    t_describe = time.monotonic() - t0
    sdp = sdp.decode()
    codec = "H265" if "H265" in sdp or "HEVC" in sdp else "H264"
    vchan = r.play(url, sdp)
    t_first = t_key = None
    buf = r.buf
    while t_key is None and time.monotonic() - t0 < 40:
        while len(buf) < 4:
            buf += r.sock.recv(65536)
        if buf[0] != 0x24:
            i = buf.find(b"$")
            buf = buf[i:] if i >= 0 else b""
            continue
        chn, n = buf[1], struct.unpack(">H", buf[2:4])[0]
        while len(buf) < 4 + n:
            buf += r.sock.recv(65536)
        pkt, buf = buf[4:4 + n], buf[4 + n:]
        if chn != vchan:
            continue
        payload = pkt[12 + 4 * (pkt[0] & 0x0F):]
        if t_first is None:
            t_first = time.monotonic() - t0
        if payload and is_key(payload, codec):
            t_key = time.monotonic() - t0
    r.sock.close()
    return {"codec": body.get("codec", codec), "start_reply": round(t_reply, 3), "describe_ok": round(t_describe, 3),
            "describe_tries": tries, "first_video_packet": t_first and round(t_first, 3),
            "first_keyframe": t_key and round(t_key, 3)}


def keep(url, creds):
    r = Rtsp(url, creds.get("username", ""), creds.get("password", ""))
    st, _, sdp = r.request("DESCRIBE", url, ["Accept: application/sdp"])
    r.play(url, sdp.decode())
    while r.sock.recv(65536):
        pass


def main():
    user = os.environ.get("VMS_USER", "admin")
    password = os.environ.get("VMS_PASSWORD") or sys.exit("set VMS_PASSWORD")
    st, body = http("POST", "/auth/login", body={"username": user, "password": password})
    if st != 200:
        sys.exit(f"login failed: {st}")
    token = body["access_token"]
    st, creds = http("GET", "/restream/credentials", token)
    creds = creds if st == 200 else {}
    if WARM:
        st, body = http("POST", f"/cameras/{CAM}/restream/start", token)
        threading.Thread(target=keep, args=(body["restream_url"], creds), daemon=True).start()
        time.sleep(6)
    for _ in range(RUNS):
        print(json.dumps(run(token, creds)), flush=True)
        time.sleep(1.7)


main()
