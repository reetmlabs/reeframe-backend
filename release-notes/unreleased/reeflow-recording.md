### Added

- Cameras on the reeflow engine record. Chunks keep their names and folders (`cam_<id>/cam_<id>_<session>_chunk<n>.mp4`) and the same chunk events, so the database, playback, export and retention see no difference. Each Chunk keeps its index at the front and a journal next to it while open, so it plays while recording, and a Chunk left open by a crash is repaired when the daemon starts. Recording shares the camera connection with restreams. Stopping recording waits for the last Chunk to close.
