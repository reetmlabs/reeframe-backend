### Changed

- `POST /cameras/{id}/restream/start` serves `restream_url` before it replies and adds `codec` (`null` until the camera first sent video) and `live` (video flows now) to the reply. A DESCRIBE on the URL waits for the camera's answer instead of answering 404 while the stream starts, so a viewer can open it at once. A camera known to be down answers an error and its restream is given up. Restreams auto-started at boot start side by side.
