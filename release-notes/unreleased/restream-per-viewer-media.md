### Fixed

- Two restream viewers of one camera that connect through different ports, for example a published Docker port and the direct one, both get video. Before, only the one that connected last did.
- A restream viewer that stops reading for a while gets video again once it reads again, starting at the next keyframe. Before, it got nothing more while other viewers of the camera kept playing.

### Changed

- A restream viewer starts at once with the video since the camera's last keyframe, instead of waiting for its next keyframe. Viewers that connect together no longer wait for each other.
