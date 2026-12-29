### Security

- Stored credentials use a new format, `enc:v2:<key id>:...`. Each value is encrypted with an HKDF subkey of `encryption_key`, and its table, row id and field are the associated data, so a value moved to another row or field no longer decrypts. Values from older versions still decrypt. Run `vms-daemon reencrypt` once after upgrading to rewrite them.
- The encryption key can be rotated. Set the new `encryption_key`, put the old one in `encryption_key_previous` (`VMS_ENCRYPTION_KEY_PREVIOUS='["<old key>"]'`), run `vms-daemon reencrypt`, then remove the old key. A value under a key that isn't configured gives an error naming that key.
- The `encrypt` pipeline action writes format version 2. It uses its own subkey for the `default` key, and each chunk's associated data holds its index and a final flag, so reordered, dropped or cut-off chunks are detected. `vms-daemon decrypt-file <in> <out> [--key-ref <name>]` decrypts these files.
- `key_ref` may only use letters, digits, `_` and `-`. Pipelines with any other value fail validation and at run time.
