### Added

- On the reeflow engine the RTSP restream takes viewers from the local network only (private, loopback, link-local and IPv6 unique local addresses) and asks for Digest authentication with the site's restream credentials. They are created at first start and stored encrypted. Restream URLs still carry no credentials; `GET /restream/credentials` gives them to authenticated users. Viewing from outside the local network goes through WebRTC sessions.
