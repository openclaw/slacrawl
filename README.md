# slacrawl 💾 — Your Slack history, on your terms.

[![CI](https://img.shields.io/github/actions/workflow/status/openclaw/slacrawl/ci.yml?branch=main&style=flat-square&label=ci)](https://github.com/openclaw/slacrawl/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/openclaw/slacrawl?style=flat-square)](https://github.com/openclaw/slacrawl/releases/latest)
[![Go](https://img.shields.io/github/go-mod/go-version/openclaw/slacrawl?style=flat-square)](https://go.dev/)
[![Platform](https://img.shields.io/badge/platform-macOS%20%7C%20Linux-lightgrey?style=flat-square)](https://github.com/openclaw/slacrawl/releases/latest)
[![License](https://img.shields.io/github/license/openclaw/slacrawl?style=flat-square)](LICENSE)
[![Homebrew](https://img.shields.io/badge/homebrew-openclaw%2Ftap-FBB040?style=flat-square&logo=homebrew&logoColor=black)](https://github.com/openclaw/homebrew-tap)

`slacrawl` mirrors Slack workspace data into local SQLite for full-text search, terminal browsing, reporting, and read-only SQL. It is for people who want a queryable Slack archive that stays under their control.

<p align="center">
  <img src="screenshot.png" alt="slacrawl terminal interface showing archived Slack messages" width="801">
</p>

## Install

Homebrew is the shortest path on macOS or Linux:

```sh
brew install openclaw/tap/slacrawl
```

The tap can trail the newest release. [GitHub Releases](https://github.com/openclaw/slacrawl/releases/latest) provides signed and notarized macOS archives, Linux archives, and Debian/RPM packages for AMD64 and ARM64.

To build the latest source, install Go 1.27.0 or newer, then run:

```sh
git clone https://github.com/openclaw/slacrawl.git
cd slacrawl
make build
./bin/slacrawl --help
```

macOS binaries require macOS 13 or newer.

The repository also includes a [`Dockerfile`](Dockerfile) for container builds.

## Quick start

Set `SLACK_BOT_TOKEN`, or `SLACK_USER_TOKEN` for user-only API sync, to a token that can read the workspace. Then replace the example workspace and channel IDs:

```sh
slacrawl init --workspace T01234567
slacrawl doctor
slacrawl sync --source bot --channels C01234567
slacrawl search "incident"
slacrawl tui
```

`init` writes `~/.slacrawl/config.toml`; database-backed commands use `~/.slacrawl/slacrawl.db` by default. A configured bot takes precedence; failed bot authentication never falls back to the user token. Without a bot, the user owns discovery, profiles and history. Live Socket Mode tailing still requires both bot and app tokens.

Slacrawl prefers the user token for historical replies and optional DMs. With no
user token configured, API sync fetches channel replies with the bot where its
scopes and membership permit; workspace thread coverage stays partial. A rejected
user credential never triggers bot reply fallback.

Already have a Slack export? Import its ZIP or extracted directory instead of syncing from the API:

```sh
slacrawl import ~/Downloads/slack-export.zip --workspace T01234567
```

Set `[sync].include_dms = false` in the selected config to exclude DM and group-DM
conversations from workspace JSON export imports. Unqualified types or ambiguous
conversation ownership stop the import. Omitted/true retain DM inclusion.
Dry-run checks the export without initializing or repairing the archive.
See [Slack export admission](docs/configuration.md#slack-export-admission) for
supported formats, file-change detection, and privacy limits.

## Choose an ingestion source

Every source feeds the same SQLite archive and search index.

| Source | Command | Use it for |
| --- | --- | --- |
| Slack API | `slacrawl sync --source bot` | Token-backed channel history, users, threads, and incremental refreshes |
| Slack Desktop | `slacrawl sync --source wiretap` | Read-only recovery from local desktop caches on macOS and Linux, plus [Windows path detection](docs/desktop-mode.md#path-detection) for source builds |
| MCP connector | `slacrawl sync --source mcp --workspace T01234567` | Connector-backed history without a direct Slack API integration |
| External provider | `slacrawl sync --source provider:archive --workspace T01234567` | A trusted local JSONL adapter for another archive |
| Slack export | `slacrawl import <path> --workspace T01234567` | ZIP or directory exports |

Treat one config and database as one visibility boundary. Keep personal and company archives in separate configs, database paths, and share remotes. See [Configuration](docs/configuration.md) for tokens, multiple workspaces, MCP, external providers, media caching, and source precedence; see [Desktop mode](docs/desktop-mode.md) for local-cache coverage and limitations.

Ordinary API sync also revisits retained thread roots, keeping unfinished replies
work across restarts and token changes. Explicit `--since` and Tail repair leave
that backlog alone. See [Retained API threads](docs/configuration.md#retained-api-threads)
for scope and partial-coverage behavior.

Inactive [Linux acquisition templates](docs/configuration.md#scheduled-postgresql-acquisition)
run PostgreSQL-owned `acquire` under `operations/`; installation and source
qualification are separate. They cover message creations only.

For local SQLite API acquisition, `sync --incremental` requires explicit workspace
and channels, disabled joining/media and no automatic Git-share imports. It
refuses missing local history checkpoints instead of starting a backfill; see
[qualified incremental acquisition](docs/configuration.md#archive-schema-upgrades).

External provider v1 sync rejects `[sync].include_dms = false` before reading its
checkpoint or launching the adapter. Use API sync or a supported Slack workspace
JSON export when excluding DMs. Omitted/true retain provider intake behavior.

Ordinary MCP sync also preserves unfinished replies across history overwrites
and restarts. Explicit `--since`, including `--full --since`, reads only threads
whose roots are returned in history, including roots identified by archived
children, and leaves older pending work alone. See
[Retained MCP threads](docs/configuration.md#retained-mcp-threads) for missing
thread tools, cancellation and partial-coverage behavior.

Native MCP history/replies responses that report more pages or Slack history/message limits
retain valid fetched writes but stop with an error before advancing successful
sync state. See [native response coverage](docs/configuration.md#native-response-coverage).

Desktop recovery includes unsent drafts by default. Set
`[slack.desktop].include_drafts = false` to exclude future draft ingestion;
drafts already archived remain unchanged. Set `[sync].include_dms = false` to
also exclude future desktop DM intake; unclassified cache records are omitted
and reported. See [Desktop admission limits](docs/desktop-mode.md#excluding-direct-messages).

## Explore the archive

Search uses SQLite FTS5 with a substring fallback. The same archive is available through the TUI, structured commands, and read-only SQL:

```sh
slacrawl report
slacrawl messages --limit 20
slacrawl sql 'select channel_id, count(*) from messages group by channel_id;'
slacrawl --json status
```

Use `--format text`, `--format json`, or `--format log` on commands that support structured output. Color turns off when stdout is not a TTY; `--no-color` and `NO_COLOR=1` force plain output.

`metadata` also accepts `--format` after the command, such as `slacrawl metadata --format=json`. Its `--json` flag takes precedence over `--format`.

Schema 9 retains a private, key-only native change journal and exposes its generation
and sequence anchors in `status --json`. This is the foundation for later
incremental delivery; no delivery worker or journal compaction is enabled. See
[the journal contract](SPEC.md#native-change-journal).

Library callers can capture a bounded, read-only six-table native seed at one
consistent journal head and project it through the private archive profile.
This does not deliver data or qualify an incremental baseline; see
[native seed capture](SPEC.md#bounded-native-seed-capture).

The internal delivery API upgrades recognized version-1 outboxes to version 2
on open, preserving pending requests and receipts exactly. Older binaries
reject the upgraded file. Explicit library callers can stage a complete private
seed and resume exact requests through the existing delivery driver; only the
final verified receipt qualifies its native baseline. Ambiguous keys retain
evidence but block completion. No scheduler is enabled. See
[the outbox contract](SPEC.md#local-delivery-outbox).

Explicit operator commands are available as `slacrawl delivery init`,
`stage-seed`, `stage-changes`, `deliver`, and `cycle`. They require a separately qualified private scope,
explicit native/outbox paths and bounded operations; `deliver` and `cycle` contact the
registered service using `CRAWL_REMOTE_TOKEN` (or `--token-env`). They neither
sync nor migrate the source/outbox and reject `--config`. See
[the command and scope contract](SPEC.md#operator-delivery-commands) before use.
Incremental staging uses the latest receipt-qualified baseline; unchanged H is
a no-op, while excluded changes still require an empty part and receipt. The
cycle resumes pending requests before capture and stops on failed or incomplete
resume. Use an external source/outbox lock when scheduling; the command itself
does not install or enable a timer. Inactive Linux units under
`operations/` require separate source, limit and credential qualification before
installation.

## Read a cloud archive

Exchange a local GitHub credential for an archive session. Only the explicitly
named environment variable is read; the returned session is stored in the OS
keyring, bound to the endpoint, archive and selected config. Config promotion is
atomic; a failed save preserves the previous session. Existing local settings remain.

```sh
slacrawl --config cloud.toml remote login --endpoint https://archive.example.com \
  --archive SOURCE --github-token-env GITHUB_TOKEN
slacrawl --config cloud.toml remote whoami --json
slacrawl --config cloud.toml remote status --json
slacrawl --config cloud.toml messages --channel CHANNEL --limit 50
slacrawl --config cloud.toml messages --channel CHANNEL --thread TIMESTAMP
```

Cloud `status`, `doctor` and message reads use the configured session. Explicit
`remote.auth.token_source = "keyring"` never falls back to an environment token
if the keyring is unavailable. Existing environment-token configs remain valid.
Cloud search and unsupported local commands fail explicitly; they do not open
SQLite. Login grants only the permissions returned by the existing archive API.
Acquisition still takes its separately selected publisher token via `--token-env`.

## Collect directly into PostgreSQL

For an already admitted and explicitly prepared PostgreSQL Slack source:

```sh
slacrawl --json acquire --origin https://archive.example.com --archive SOURCE \
  --workspace WORKSPACE --channel CHANNEL --source api-bot \
  --since 2026-11-19T00:00:00Z --until 2026-11-20T00:00:00Z \
  --max-pages 20 --timeout 10m
```

The publisher token comes from `CRAWL_REMOTE_TOKEN` (or `--token-env`). Slack
credentials use the existing `SLACK_BOT_TOKEN`/`SLACK_USER_TOKEN` configuration.
Select `api-bot` or `api-user` explicitly; there is no credential fallback.
An explicit global `--config` can supply existing workspace credential mappings.
This command does not discover or open a local archive, outbox, cache or notifier.

The first channel/API-class interval requires `--since`. Later invocations use
its server checkpoint. Interrupted runs resume their original window and cursor;
conflicting explicit flags are rejected. A bounded result retains unfinished
work in PostgreSQL. Transport uncertainty stops the command: rerun the same
scope to reconcile server state, rather than generating a replacement request.

Only completed runs become visible. Existing message revisions and richer file
fields are preserved through the scoped API lookup. Changed message revisions
stop with an explicit refresh requirement. This is channel message-creation
collection: it does not traverse replies or certify edits, deletions, historical
completeness, or visibility under a different token class. No schedule is enabled.

## Keep it current

Run an incremental API refresh after the first sync:

```sh
slacrawl sync --source bot
```

Use `--latest-only` to update only channels that already have local history, `tail` for Socket Mode events, or `watch` for recurring desktop-cache refreshes. Ordinary incremental sync preserves retention cutoffs; `--full`, an older explicit `--since`, desktop ingestion, or imports can deliberately restore older records.

Scheduled API syncs can wait up to 15 minutes per workspace for Slack rate limits. If the wait budget runs out, rerun the same command. Sync prioritizes unfinished channels and keeps completed pages. See [rate limits and resuming sync](docs/commands.md#rate-limits-and-resuming-sync).

API sync retains valid fetched pages but reports an error when Slack still signals more results without a continuation cursor, or reports a history/message limit. The attempted interval stays pending instead of advancing successful coverage. See [API history completeness](docs/configuration.md#api-history-completeness).

## Share an archive

One machine can publish compressed, git-backed snapshots while other machines subscribe and query locally without Slack credentials. Routine updates merge safely and preserve destination-only rows; exact replacement requires `update --restore`.

See [Git archive sharing](docs/git-archive-sharing.md) for publisher and subscriber setup, snapshot tags, media behavior, and restore semantics.

## Retention

`purge` previews its effect unless `--force` is supplied:

```sh
slacrawl purge --older-than 90d
slacrawl purge --older-than 90d --force --vacuum
```

Use `slacrawl purge --dedupe-message-events` without a cutoff to preview repeated Slack API and Desktop events. Add `--force --vacuum` after backing up to remove repeats and reclaim space while keeping messages and real changes. This also removes repeats caused by Slack regenerating block IDs. The private change journal stays intact.

Threads are retained or removed as a unit based on the parent timestamp. See [Retention purge](docs/retention.md) for workspace scoping, message-event compaction, cached media, and git-backed archive behavior.

## Commands

| Area | Commands |
| --- | --- |
| Setup and health | `init`, `doctor`, `status`, `check-update` |
| Ingest and refresh | `sync`, `import`, `tail`, `watch`, `files` |
| Browse and query | `search`, `tui`, `messages`, `mentions`, `users`, `channels`, `sql` |
| Reports | `report`, `digest`, `analytics` |
| Offline projections | `export prepare`, `export build`, `export verify` |
| Git snapshots | `publish`, `subscribe`, `update` |
| Automation | `metadata`, `completion` |

The [command reference](docs/commands.md) describes every command, output modes, shell completion, and common workflows. `slacrawl <command> --help` is the authoritative flag reference.

## Development

```sh
make build
make test
make check
```

`make check` runs the local CI gates, including formatting, vet, vulnerability and dead-code checks, tests, CLI smoke tests, and a release snapshot. Read [`CONTRIBUTING.md`](CONTRIBUTING.md) before changing behavior and [`SPEC.md`](SPEC.md) for the implementation contract.

## License

MIT. Built by [Vincent Koc](https://github.com/vincentkoc).
