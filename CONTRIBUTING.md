# Contributing to slacrawl

Thanks for contributing. This project is still early, so the main goal is to keep changes small, testable, and aligned with the current product contract in [`SPEC.md`](./SPEC.md).

## Before You Start

- Read [`SPEC.md`](./SPEC.md) before changing behavior or CLI surfaces.
- Open an issue first for larger changes, new commands, or scope changes.
- Keep secrets and real Slack workspace data out of git, screenshots, fixtures, and examples.

## Local Setup

Requirements:

- Go `1.27.0+`
- SQLite with FTS5 support

The module selects Go `1.27.5` as its preferred build toolchain, matching CI and the container build. Go's automatic toolchain selection downloads it when needed; the supported minimum remains `1.27.0`.

Build and test:

```bash
make build
make check
```

`make check` includes the race detector and workflow syntax validation. CI runs
the race-enabled suite on Linux with Go 1.27.5 and the regular suite on macOS 27
with Go 1.27.5, with Node.js 26.13.0 available for Desktop decoding tests.
The macOS job uses the Apple Silicon `xcode-27` runner and retains the macOS 13
deployment target. Both platforms run the same `make smoke` CLI checks. Dependency updates wait at
least two days after release; Dependabot uses the same cooldown.
Keep `modernc.org/libc` at the exact version required by the selected SQLite
driver's `go.mod`, as required by its documented libc compatibility contract.

Run the CLI locally:

```bash
go run ./cmd/slacrawl --help
```

## Development Workflow

1. Create a dedicated worktree and branch with `gwt new <branch>`.
2. Keep the branch focused on one change or one small related set of changes.
3. Update docs when behavior, flags, config, or scope changes.
4. Run tests before opening a pull request.
5. Re-read your diff for accidental secret exposure, noisy refactors, or unrelated edits.

## Pull Requests

- Use `gh` for pull request operations.
- Prefer opening draft PRs first.
- Link related issues with `Fixes: <issue>` when applicable.
- Explain the user-visible behavior change and any important tradeoffs.
- Add or update tests for behavior changes and regressions.
- Keep PRs reviewable. Smaller is better.

## Releases

GoReleaser snapshot builds stay credential-free and cross-platform:

```bash
make snapshot
```

Official releases run through the manual **Release (unified)** GitHub Actions
workflow, a thin caller of `openclaw/release-workflows`' reusable Go CLI
pipeline. The shared workflow requires an SSH-signed annotated version tag approved
by `.github/release-allowed-signers`. It builds the
GoReleaser matrix and Linux packages, signs and notarizes the macOS binaries as
OpenClaw Foundation Team ID `FWJYW4S8P8`, publishes only independently verified
bytes, updates the `slacrawl` formula in `openclaw/homebrew-tap`, verifies the
formula's archive checksums, and opens the next `Unreleased` changelog PR.
Homebrew handoff uses the repository's `HOMEBREW_TAP_TOKEN` secret and must
succeed before the release workflow completes.

CodeQL runs on every PR, `v*` tag push, and weekly on `main`. It does not run on
every `main` push. The release gate requires a successful `analyze` check on the
exact release commit. A PR merge commit or an earlier scheduled scan at a
different SHA does not qualify.

For an untagged dry run, use a successful CodeQL scan of the current `main` SHA.
If that SHA has no successful scan, dispatch CodeQL on `main` and wait for its
`analyze` job to succeed. Confirm that `main` still points to the scanned commit
before starting the dry run; if it advanced, qualify the new head first.

```bash
gh workflow run codeql.yml --repo openclaw/slacrawl --ref main
```

Then validate that release-preparation commit without creating tags, releases,
or Homebrew updates:

```bash
gh workflow run release-unified.yml --repo openclaw/slacrawl -f version=X.Y.Z -f dry_run=true
```

The dry run uses the same build, signing, and independent verification pipeline.
After it passes, select an SSH signing key listed in
`.github/release-allowed-signers` at that exact commit. Do not rely on Git's default
signing key. Create the SSH-signed annotated `vX.Y.Z` tag at that commit. Verify it
against the allowlist before pushing it. The workflow rejects unsigned or
unapproved tags and reuses the verified tag without moving it.

```bash
git -c gpg.format=ssh -c gpg.ssh.allowedSignersFile=.github/release-allowed-signers verify-tag vX.Y.Z
git push origin refs/tags/vX.Y.Z
gh workflow run release-unified.yml --repo openclaw/slacrawl -f version=X.Y.Z
```

Pushing the version tag starts CodeQL at the frozen release SHA. The shared
release gate waits up to 15 minutes for required checks on that SHA. If the scan
fails or the gate times out, rerun the failed scan or dispatch CodeQL on the
existing release tag, wait for `analyze` to succeed, then retry the release:

```bash
gh workflow run codeql.yml --repo openclaw/slacrawl --ref vX.Y.Z
```

CodeQL normally waits for uploaded results to finish processing, but a
processing-status API warning or timeout can still leave a green job. Before
retrying the release, confirm the processed CodeQL analysis matches the frozen
release SHA and has no analysis error in **Security > Code scanning** or the
code-scanning analyses API. A scan of newer `main` does not qualify an older
release tag. Do not create or move a tag, or run the release workflow, merely to
validate CodeQL.

`make release` and `scripts/release.sh` fail closed and point to that workflow.
Local commands never sign or notarize binaries or publish release artifacts. Use
`make snapshot` for credential-free packaging; `make release-snapshot` remains
a compatibility alias.

The renamed **Release Validation (legacy, manual only)** workflow remains a
non-publishing diagnostic; it never creates tags or releases.
Cloudsmith APT and RPM publication remain separate manual workflows. They
download their `.deb` and `.rpm` inputs directly from the unified pipeline's
published GitHub Release assets.

Release credentials live only in organization-approved GitHub Actions secrets.
Never place signing or App Store Connect credentials in the repository, local
release configuration, or developer environment.

## Coding Guidelines

- Prefer Go stdlib and small, stable dependencies.
- Use explicit structs and straightforward control flow.
- Preserve the local-first model. Do not introduce remote storage requirements for core usage.
- Surface partial-coverage states explicitly in `doctor`, `status`, or command output instead of hiding them.
- Add comments only when the reason for Slack-specific behavior is not obvious from the code.

## Documentation

- Keep [`README.md`](./README.md), [`SPEC.md`](./SPEC.md), and examples in sync with the implementation.
- Do not document features as supported until they are actually implemented.
- When changing config keys or defaults, update [`config.example.toml`](./config.example.toml).

## Testing Expectations

- Run `make check` before opening a PR.
- Add targeted tests when changing parsing, normalization, config loading, store behavior, or CLI output.
- If a known failing test blocks your branch, call that out clearly in the PR description.

## Reporting Bugs

When filing an issue, include:

- what you ran
- what you expected
- what happened instead
- relevant config snippets with secrets removed
- platform details such as OS, Go version, and whether Slack Desktop discovery was involved
