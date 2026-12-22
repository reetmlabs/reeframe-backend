### What's new

- `api.trusted_proxies` lists the reverse proxies in front of the API. For requests from them, the activity log takes the client address from `Forwarded` or `X-Forwarded-For`; the headers of anyone else are ignored. Empty by default, which keeps the TCP peer as the client.

### Changed

- The RTSP restream refuses viewers connecting from a trusted proxy's address, since RTSP can't say who is behind it. Players on the proxy's own machine are refused too.
