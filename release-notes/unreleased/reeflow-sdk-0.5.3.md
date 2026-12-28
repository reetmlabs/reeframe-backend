### Changed

- Builds on the reeflow SDK 0.5.3. Its recorder keeps rotated recording chunks on the stream's timeline and reports each chunk's real MP4 duration. When a camera skips more than 1 s of frames, it closes the chunk, so the skipped time shows as a gap in `GET /recordings/coverage` instead of being hidden inside a chunk. The backend still keeps chunks from overlapping, and logs a warning if it has to move a chunk's start.
