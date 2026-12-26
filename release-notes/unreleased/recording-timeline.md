### Fixed

- Recording chunks no longer overlap after camera frames arrive late. A chunk that follows the last one without missing footage now starts where that one ended, instead of at the time its first frame arrived; after missing footage it starts at the wall clock, never before the last one ended. A chunk's end time is its start plus the media in its file.
- `GET /recordings/coverage` joins gaps of up to 1 second instead of 5, so a camera that was gone for a few seconds shows as a gap. The daily summary keeps its 5 second rule.
