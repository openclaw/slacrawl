# Retention Purge

`slacrawl purge` previews or removes messages older than an exclusive cutoff.
Threads use their parent timestamp, so an expired parent and all of its replies
are purged together even when a reply itself is newer than the cutoff.
Unsent desktop drafts are independent records and use their own draft timestamp
or last update time, including drafts that reply to an expired thread.
Legacy draft update times stored at whole-second precision are retained when
they fall within the cutoff second rather than risking deletion of a newer draft.

Choose either a relative duration or an absolute cutoff.

```bash
slacrawl purge --older-than 90d
slacrawl purge --before 2026-01-01
slacrawl purge --before 2026-01-01T12:00:00Z
```

Dates without a time use midnight UTC. Relative durations accept Go duration
syntax such as `2160h` plus the `Nd` day shorthand.

## Safety

By default, purge reports affected messages, related rows and unreferenced
cached files without deleting them.

```bash
slacrawl --json purge --workspace T01234567 --older-than 90d
```

Omit `--workspace` to purge all workspaces in the archive.

Workspace-scoped purge carries `workspace_id` through its temporary selection
and deletion set. The archive schema still treats Slack `channel_id` plus `ts`
as the persistent message identity, so imports and syncs must not create two
messages with the same `channel_id` and `ts` in different workspaces.

Review the preview before repeating the command with `--force`.

```bash
slacrawl purge --workspace T01234567 --older-than 90d --force
```

Retained messages can also accumulate historical snapshots. Add
`--keep-message-events N` to preview keeping only the newest `N` events for
each message, event type, and source.

```bash
slacrawl --json purge --older-than 90d --keep-message-events 5
slacrawl purge --older-than 90d --keep-message-events 5 --force --vacuum
```

The preview reports `compacted_message_events` without changing the database.
Compaction never removes the canonical current row in `messages`, does not mix
event sources or event types, and follows `--workspace` when supplied.

SQLite deletes each selected message, its event history, file metadata,
mentions, embedding jobs and full-text search entries in one transaction.

Consecutive identical message snapshots are suppressed during normal ingest.
Real transitions, including a value changing and later reverting, remain in
event history.

When a complete message payload no longer contains a previously stored file or
mention, Slacrawl retains that subordinate row with `deleted_at`,
`deletion_source`, and `deletion_reason`. An explicit parent-message delete does
the same. Normal file, mention, digest, and search reads exclude those
tombstones. A later authoritative payload can resurrect the same stable row.

Workspaces, channels, users and sync state remain. Purge records retention
floors for the affected scope and channels. Ordinary incremental API and MCP
syncs respect these floors, as does [desktop recovery of sent messages](desktop-mode.md#retention-after-purge).
This also excludes new replies to expired threads. A full API sync, an older
explicit `--since` or an import can restore history still available at the
source. Desktop drafts can return on a later refresh.

## Cached media

By default, purge removes cached files without a remaining database reference.
Use `--keep-media` to leave the cache untouched.

```bash
slacrawl purge --older-than 90d --force --keep-media
```

Each forced cleanup scans the cache for unreferenced files, so a later purge
retries files left behind by an earlier filesystem error. If an error says
`database purge committed`, the database changes have already taken effect.

## Database Size

SQLite reuses pages freed by deletion, but the database file usually keeps its
current filesystem size. Add `--vacuum` to a forced purge to compact the file.

```bash
slacrawl purge --older-than 90d --force --vacuum
```

`VACUUM` requires additional temporary disk space and holds an exclusive
database operation while it rebuilds the file.

## Git-Backed Archives

Purge changes the local database only. Publishing a snapshot after purging does
not delete rows on normal readers because absence from a snapshot is not a
deletion signal. Use an explicit `update --restore` on a reader when it must
exactly adopt the published retention set. A historical restore uses
`update --restore --ref <tag-or-commit>` and can bring back records removed
locally.
