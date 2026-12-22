### Changed

- On the reeflow engine, a changed camera URL is used at once: the stream reconnects to it. A changed sub URL no longer closes the sub stream. Stopping a restream ends only its RTSP viewers, so WebRTC sessions on that camera keep playing. Builds with the `reeflow-decode` feature find reeflow's FFmpeg through an rpath and need no `LD_LIBRARY_PATH`.
