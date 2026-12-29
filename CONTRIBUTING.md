# Contributing

Thanks for helping. Bug reports, fixes and small focused features are all welcome.

## Contributor License Agreement

Every contributor signs the [Contributor License Agreement](CLA.md) once.
The CLA Assistant bot asks for it on your first pull request, and the pull
request can't be merged until it's signed. You keep the copyright to your
work. The CLA lets the project use your contribution under the Apache
License 2.0 and under other licenses in the future.

## Setup

Install the build dependencies listed in the README, then:

```bash
cargo build
CARGO_INCREMENTAL=0 cargo test --workspace --all-targets
```

Run tests with `CARGO_INCREMENTAL=0`: the incremental cache of every test binary takes several GB and doesn't speed up a full test run. The dev profile keeps only line tables for the workspace crates and no debug info for dependencies, which keeps `target/` small and still gives file and line numbers in backtraces. The release profile is unchanged.

The GStreamer tests need the `good`, `bad`, `ugly` and `libav` plugin sets installed.

To try the daemon without real cameras, `test_camera_server.py` serves test RTSP streams from a video file:

```bash
python3 test_camera_server.py sample.mp4    # rtsp://localhost:8556/high and /low
```

## Before opening a pull request

CI runs these, and all of them must pass:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
CARGO_INCREMENTAL=0 cargo test --workspace --all-targets
cargo deny --all-features check licenses bans sources
```

Security advisories are not checked on pull requests. A daily workflow runs `cargo deny check advisories` and opens or updates an issue when it finds any. The first clean run closes the issue.

- Keep a pull request to one change. Put a fix and its regression test in separate commits.
- Commit messages are one imperative line, for example `Retry a failed codec link on first connect`.
- Add a test that would have caught the bug when the existing test setup makes that practical.
- Comment the non-obvious "why", not what the code already says.
- If users will notice the change, add a release note as its own file in `release-notes/unreleased/`. [release-notes/unreleased/README.md](release-notes/unreleased/README.md) describes the format.

## Working on several branches at once

Use one git worktree per branch, so each branch has its own folder and its own `target/` directory:

```bash
git worktree add ../ReeframeBackend-<name> -b <branch> origin/main
cd ../ReeframeBackend-<name>
```

Tests that listen on a socket bind port 0 and use the port the OS picks, so `cargo test` can run in several worktrees at the same time. Keep it that way in new tests. Benchmarks and other timing-sensitive runs are skewed by test runs in other worktrees, so run them on their own.

Every worktree compiles all the dependencies again. [sccache](https://github.com/mozilla/sccache) caches compiled crates and shares them between worktrees. Install it for your user (`cargo install sccache --locked`) and set the wrapper in your shell profile:

```bash
export RUSTC_WRAPPER=sccache
```

`sccache --show-stats` shows whether builds hit the cache. Crates in this workspace still compile in every worktree, because sccache doesn't cache crates that use incremental compilation. Remove a worktree you're done with with `git worktree remove ../ReeframeBackend-<name>`. That also deletes its `target/`.

## Reporting bugs

Open an issue with what you expected, what happened, and the relevant daemon log lines (`RUST_LOG=debug` helps). Include the camera make and model for stream problems.

## License

By contributing you agree that your contributions are licensed under the project's [Apache-2.0 license](LICENSE), under the terms of the [CLA](CLA.md).
