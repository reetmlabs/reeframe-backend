### Changed

- Builds on the reeflow SDK 0.5.1. A new RTSP restream viewer now starts at the stream's current keyframe, so joining a live stream that is already playing shows video at once instead of after up to one keyframe interval. The docs recommend a 1 s keyframe interval on camera sub streams so a cold live start is quick too.
