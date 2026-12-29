### Security

- Failed sign-ins lock the user name after 5 within 15 minutes, and the client address after 20, for 15 minutes. A locked sign-in answers `429` with `Retry-After`. Unknown user names take as long to refuse as wrong passwords.
- `POST /auth/logout` now ends every session of the user, and so do a password change, a role change and disabling the account. Refresh tokens issued before are refused. New column `users.tokens_revoked_at`.
- Local JWTs carry `aud: "reeframe-backend"` and a millisecond `iat_ms`. Tokens issued before this version are refused, so everyone signs in once after upgrading.
- Passwords longer than 72 bytes are refused instead of being cut short by bcrypt.
