### Security

- SFTP uploads now use russh instead of libssh2, so the backend no longer links OpenSSL. russh runs on aws-lc-rs and offers the hybrid key exchange mlkem768x25519-sha256 first.
- SFTP destinations pin the server's host key in `host_key_sha256` (`SHA256:...`). A server whose key doesn't match is refused before any credential is sent. Without a pin, the first successful upload pins the key it saw. Updating the destination keeps the pin while host and port stay the same.
- The SFTP key passphrase (`private_key_passphrase`) is now stored encrypted like the other credentials, and masked on read. An existing plaintext value is encrypted the next time the destination is saved.
