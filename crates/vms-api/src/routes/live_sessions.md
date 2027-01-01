## Session flow

1. Create a peer connection with the transceivers and DataChannels below, make an offer, set it as the local description and wait for ICE gathering to finish, so the offer carries the client's candidates. There is no endpoint for trickling candidates later.
2. `POST /live/sessions` with the offer as the body, `Content-Type: application/sdp`, and the usual `Authorization: Bearer <JWT>` or `X-API-Key`.
3. The reply is `201 Created`, `Content-Type: application/sdp`, with the answer as the body and `Location: /live/sessions/{id}`. Set it as the remote description. The answer carries every server candidate: a host candidate on the UDP port of `webrtc.udp_bind` (default 8556) at each address of `webrtc.announce_ip`, or at the server's LAN address. No STUN or TURN servers are used.
4. When the `ctl` DataChannel opens, send `ping` every second and ask for cameras with `live.start`.
5. When the client's network changes, or ICE disconnects, restart ICE instead of opening a new session: call `restartIce()`, make a new offer, wait for ICE gathering, and `PATCH` the `Location` path with it (`Content-Type: application/sdp`). The offer keeps the session's m-lines and mids, with new ICE credentials. The reply is `200 OK` with the new answer; set it as the remote description. The session id, the `ctl` DataChannel and what each mid plays stay, and video goes on once ICE connects again. Restart within 30 s of the disconnect, before the session ends.
6. `DELETE` the `Location` path to end the session. A session also ends when ICE doesn't connect within 30 s, or stays disconnected for 30 s. No message on `ctl` announces the end; the peer connection just closes.

The session is held to the current role of the user who opened it: live view needs `live.view`, playback and recorded stills need `recordings.read`, and talk-back needs `talk` (Admin and Operator by default). It keeps running after the token that opened it expires. The server closes it when the user is disabled or deleted or gets another role or a new password. It also closes when the user signs out on the device that opened it (`POST /auth/logout`), or signs out everywhere (`POST /auth/logout/all`). A token issued before such a change, or by a signed-out device, can't open new sessions, and gets 401. So does a Coordinator site token issued before the Coordinator revoked the user's access. Sessions opened with such a token close when the Coordinator revokes it. The server runs at most `webrtc.max_sessions` sessions (default 32), shared with sessions opened through the Coordinator.

## The offer

- **Video**: 1 to 16 `recvonly` video m-lines. Each mid shows one camera at a time; `live.start` on a mid replaces what it showed. Offer all the mids you'll need up front: a second offer for the same session isn't supported.
- **Video codecs**: H.264, and H.265 if the client decodes it. Camera video is passed through, never transcoded, so the client receives the camera's own profile (often High) whatever `profile-level-id` it offered. If a camera's stream is H.265 and the offer has no H.265, the server uses the camera's other stream and says so with `reason: "codec"`. Keyframe requests (PLI/FIR) are ignored. Negotiate transport-wide congestion control (`transport-cc`): the server judges the link from it, and without it quality only changes when the client asks.
- **Audio** (optional, one m-line): `recvonly` for camera audio, `sendonly` for talk-back, `sendrecv` for both. Opus, PCMU and PCMA can be offered. Camera audio is passed through, so its codec must be among those offered (cameras sending AAC get `stream_failed`). Talk-back audio goes to the camera unchanged, so send a codec the camera's backchannel takes (PCMU or PCMA for most cameras).
- **DataChannels**: open them from the client, in-band (not pre-negotiated), ordered and reliable:
  - `ctl`: required. JSON text messages; binary messages are ignored.
  - `frames`: needed only for playback and stills. Binary messages of up to 65,536 bytes.
- **ICE and DTLS**: the server is a full ICE agent. Offer `a=setup:actpass`; the server answers passive, so the client is the DTLS client (DTLS 1.2). The offer may be at most 64 KiB.

## `ctl` messages

Every message is one JSON object with `id`, `type` and `v`. `v` is always `1`.
- `id` is a number or a string of at most 64 bytes, and is echoed in the reply. `playback.index`, `playback.frames` and `still` need an integer `id` from 0 to 4294967295, because it tags their data on `frames`.
- Messages the server sends on its own have `"id": null`.
- Limits: 16 KiB per message, nesting at most 4 deep, at most 32 messages per second (pings included).
- `camera` is the camera's id, as `GET /cameras` gives it. A `mid` is one of the offer's video mids.
- Times are integer microseconds since 1970.
- Unknown fields are ignored.

Requests:

| type | fields | reply on success |
|---|---|---|
| `live.start` | `camera`, `mid`, optional `quality`: `main` or `sub` | `quality.state` once the stream plays |
| `live.stop` | `mid` | none |
| `quality.set` | `mid`, `quality`: `main`, `sub` or `auto_floor`, optional `max_kbps` (a bitrate cap, below) | `quality.state` at once |
| `audio.start` | `camera` | none; the camera's audio plays on the audio m-line |
| `audio.stop` | | none |
| `talk.request` | `camera` | `talk.state` |
| `talk.release` | `camera` | `talk.state` `released` |
| `ping` | | `pong` |
| `playback.index` | `camera`, `from`, `to` (at most 24 h apart) | none; the index comes on `frames` |
| `playback.frames` | `camera`, `from`, `to` | none; the frames come on `frames` |
| `still` | `camera`, optional `at` (a recorded frame; left out: the picture now), optional `width` and `height` (even, 16 to 3840; default 640x360) | none; a JPEG comes on `frames` |
| `playback.stop` | `request`: the `id` of a running playback or still | none |
| `cameras.list` | optional `after` | `cameras`; see `ctl_cameras.md` |
| `recordings.days` | `camera`, optional `from` and `to` (dates as `yyyy-mm-dd`) | `recordings.days`: the days with recordings and the earliest recording; see `ctl_cameras.md` |
| `recordings.ranges` | `camera`, `from`, `to` (at most 7 days apart) | `recordings.ranges`: the recorded stretches of the window, for a timeline; see `ctl_cameras.md` |

Examples:

```json
{"id":1,"type":"live.start","v":1,"camera":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","mid":"0"}
{"id":1,"type":"quality.state","v":1,"mid":"0","requested":"sub","actual":"sub","reason":"requested"}
{"id":2,"type":"talk.request","v":1,"camera":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a"}
{"id":2,"type":"talk.state","v":1,"camera":"6f1c2a90-3b8e-4c2d-9a51-0d7e4b1f2c3a","state":"granted","holder":"0b6a4c1e-7d2f-4e8a-b3c5-9f1d2e3a4b5c"}
{"id":3,"type":"ping","v":1}
{"id":3,"type":"pong","v":1}
```

Replies and notices:

- `quality.state`: `mid`, `requested` (`main`, `sub` or `auto_floor`), `actual` (`main`, `sub` or `keyframes`), `reason` (`requested`, `congested`, `recovered`, `codec` or `capped`), and `max_kbps` when the mid is capped.
  - Live starts on the sub stream. A camera without a sub stream starts on main.
  - Asking for main switches at main's next keyframe, announced by a `quality.state` with `"id": null`. A switch with no keyframe within 10 s is cancelled.
  - `main` and `auto_floor` follow the link: down to sub when it is congested, back up when it recovers. `auto_floor` also goes down to the sub stream's keyframes only when the link is very weak.
  - `max_kbps` (integer kbit/s, 1 to 10000000; left out or `null`: no cap) caps the mid's bitrate. The cap stays with the mid, across later `live.start` requests, until a `quality.set` without it. Video isn't transcoded: the mid plays main when main's bitrate, averaged over 5 s, fits under the cap, else sub when sub's does (or isn't measured yet), else keyframes only. A stream that goes over the cap is left at its next keyframe with reason `capped`. A capped mid starts on sub and steps up to main only once main is measured under the cap and the link allows it. The link is never probed above the sum of the session's caps. A keyframe or a burst can exceed the cap briefly. A cap of 0 or out of range gets `bad_message`.
- `talk.state`: `camera`, `state`, and `holder` (the holding session's id) when `granted` or `busy`. The states:
  - `granted`
  - `busy`: someone else holds the camera; one talker per camera, RTSP talkers included.
  - `denied`: the role may not talk.
  - `unsupported`: no audio m-line to send on, or no matching backchannel codec.
  - `released`
  
  A grant with no talk audio for 60 s is released with a `released` notice.
- `error`: `code` and `message`. The codes:
  - `too_large`, `bad_message`, `bad_version`: the request can't be read.
  - `rate`: over 32 messages a second.
  - `unknown_mid`, `unknown_camera`
  - `not_started`: nothing to stop or change.
  - `no_audio`: no audio m-line to receive on.
  - `stream_failed`: the camera's stream couldn't be joined; the message says why.
  - `no_channel`: no `frames` channel.
  - `duplicate`: the `id` is already running.
  - `busy`: more than 4 playback or still requests at once.
  - `denied`: the role may not play recordings.
  - `bad_range`
  - `no_recordings`
  - `unsupported`: the request isn't available.
  - `unavailable`: the backend couldn't read what was asked for; try again.
- `pong`.
- `{"type":"unsupported"}`: the request type is unknown to this server.

When a camera's stream stops, the mids showing it stop receiving video; no message says so.

## `frames` messages

Binary, big-endian, at most 65,536 bytes each. Each message starts with an 8-byte header: `kind` (u8), `flags` (u8), two zero bytes, `request` (u32, the request's `id`). The body follows:

| kind | body |
|---|---|
| 1 config | `width` u16, `height` u16, codec string length u8, codec string (WebCodecs form, such as `avc1.640028`), then the decoder configuration record (avcC or hvcC) to the end |
| 2 frame | `time` i64 (presentation, µs since 1970), `duration` u32 (µs), `size` u32 (the whole frame), then this fragment's bytes. Flags: bit 0 keyframe, bit 1 first fragment, bit 2 last fragment. Frame data uses 4-byte length prefixes, not Annex B start codes. |
| 3 index | 24-byte entries, one per keyframe: `time` i64 (µs), `duration` u32 (µs, the GOP's length), `frames` u32, `bytes` u64. Long indexes continue over several messages. |
| 4 end | `reason` u8 (0 done, 1 size limit reached, 3 error), `resume` i64 (µs to ask from next after reason 1, -1 otherwise), `frames` u64, `bytes` u64 |
| 5 image | `time` i64 (µs), `size` u32 (the whole JPEG), then this fragment's bytes. Flags: bit 1 first fragment, bit 2 last fragment. |

- `playback.index` sends index messages, then an end message. It costs 24 bytes per GOP; to draw a timeline, `recordings.ranges` on `ctl` gives the recorded stretches in a few bytes each.
- `playback.frames` sends a config message before the first frame of each recording file, then frames in decode order from the keyframe at or before `from`, then an end message. One request stops after 64 MiB with reason 1; ask again from `resume`.
- `still` sends the image, then an end message; on failure only an end message with reason 3.
- After `playback.stop`, no end message comes: treat the stop as the request's end.
