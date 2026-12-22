### Removed

- WebRTC sessions no longer run on GStreamer's webrtcbin. They run only on reeflow's WebRTC server, so they need `media.engine = "reeflow"`; with another engine the daemon logs that WebRTC sessions are off. The session messages to and from the Coordinator are unchanged.
