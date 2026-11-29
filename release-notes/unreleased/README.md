# Unreleased notes

Each pull request with a user-visible change adds one file here, named after the change, for example `restream-two-port-clients.md`. One file per change keeps pull requests from conflicting over a shared notes file.

A note uses one or more of these headings and the text under them:

```markdown
### Fixed

- A restream viewer that stalls gets video again once it reads again.
```

- `### Breaking: <short title>` with a paragraph on what breaks and what to do about it
- `### What's new`
- `### Changed`
- `### Fixed`

Write for people who run the daemon: what changes for them, not how the code changed. Leave out changes nobody outside the code would notice.

At release time, `scripts/collect-release-notes.sh <version>` joins the notes into `release-notes/v<version>.md` and deletes them. It puts the breaking changes first, then What's new, Changed and Fixed. If `v<version>.md` already exists, the notes are added under its matching headings. `--dry-run` prints the result without writing or deleting anything. Edit the result as needed and commit it before tagging; the release workflow puts `release-notes/v<version>.md` at the top of the GitHub release.
