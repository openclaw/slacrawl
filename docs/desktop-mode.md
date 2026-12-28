# Desktop Mode

Slacrawl copies Slack Desktop’s cached state to a temporary directory, reads
the snapshot and imports records into SQLite. It never writes to Slack Desktop
storage. Only conversations cached locally are available.

## What Desktop Mode Ingests

- workspace metadata from local desktop state
- cached public and private channel metadata
- cached user/member profiles
- cached channel, DM, and MPIM message history recovered from IndexedDB redux persistence blobs
- cached thread roots and cached thread replies recovered from IndexedDB redux persistence blobs when Slack Desktop has them
- draft messages, unless `[slack.desktop].include_drafts = false`
- read markers from local persisted API calls
- custom status metadata
- object store inventory for IndexedDB drift tracking

Quoted messages and link previews remain in the parent message’s raw
attachments. DM exclusion applies to the parent conversation and leaves
quoted content intact. The decoder reads replies from message and thread
containers. It ignores message-like objects in app metadata and file shares.

To recover sent messages without archiving unsent drafts, set
`include_drafts = false` under `[slack.desktop]`. The setting applies to
desktop/wiretap sync, `watch`, and the desktop phase of all/hybrid sync. It
excludes draft-derived messages, channel hints, raw payloads, event history,
search entries, and sync draft counts before persistence. Existing archived
drafts remain unchanged. Desktop snapshots still read the cache; this setting
does not remove DMs or make an existing archive safe to publish.

## Excluding Direct Messages

Set `[sync].include_dms = false` to exclude future desktop DM intake. The policy
applies to desktop/wiretap sync, `watch`, and the desktop phase of all/hybrid
sync. Omitted/true retain the existing desktop recovery behavior.

Strict exclusion requires selected cache metadata that identifies a public or
private channel. IM/MPIM flags take exclusion precedence; ID prefixes and the
private flag alone do not prove a channel type. Conflicting or unknown type
observations from other decoded blobs veto admission, even when a richer blob
is selected. Historical metadata cannot supply missing selected classification.

Admission runs before desktop writes. It covers channel metadata, cached
messages, draft-derived rows, recent-channel hints, and read-marker checkpoints.
Every destination in a draft must be eligible and resolve to the same workspace;
otherwise the whole draft is omitted. A retained channel/message identity that
conflicts with its cache container stops the desktop phase before any writes.
Workspace and channel selectors still apply.

Sync reports **Completed with omissions** and fixed reason counts when records
are excluded or decoding is partial. With strict exclusion, unknown or heuristic
message shapes and unattributed download/expandable counts are omitted. Missing
Node prevents positive cached-channel classification. `doctor` continues to show
raw cache diagnostics; member profiles and custom statuses remain independent
metadata and are not anonymized by this policy.

This admission policy does not purge previously archived rows or certify
historical DM-origin content. Persistent channel hints retain their existing
identity model. Neither an admitted current channel type nor these controls
certify a safe export.

## Retention After Purge

Sent messages recovered from Redux caches honor the current global, workspace,
and channel retention floors when each message batch is written. Replaying a
cache cannot reinsert a purged sent message below the strongest applicable
floor, including when cache preparation happened before the purge. Replies use
their parent timestamp; a newer reply to an expired root is also omitted.
Messages at the cutoff remain eligible. An exact message row already present
below the floor can still receive updates under the usual source-priority rules.

This applies to desktop/wiretap sync, `watch`, and the desktop phase of all/hybrid
sync. Workspace/channel/profile metadata, inventory and checkpoints may still
refresh. Admission counts describe prepared input, not newly inserted rows.
Draft retention remains separate; this sent-message rule does not prevent
purged drafts from returning.

## Read-Marker Checkpoint Identity

New intake stores read markers in `sync_state` with source `desktop`, entity
type `read_marker_v1`, and a compact JSON `[workspace_id,channel_id]` key. The
workspace is the owner resolved during admission, which can differ from the
persisted call's workspace. The value remains the original timestamp string.

Users and persisted calls within the same workspace/channel still overwrite
one shared value in ingestion order. Calls from an unsorted map have no
guaranteed winner; this is neither a maximum timestamp nor per-user read state.

Legacy `read_marker` channel-only rows remain historical evidence. New intake
does not read, attribute, migrate, update or delete them. SQL consumers of new
markers must use the versioned namespace and tuple key. Channel metadata cannot
safely identify the owner of an old marker.

Both namespaces retain normal snapshot behavior: export carries them, merge
keeps existing local conflicts, and Restore replaces rows from the snapshot.
Message purge does not clear these markers. Marker counts still describe
admitted calls, and writes keep their existing contribution to archive freshness;
neither counts nor markers certify historical message coverage.

## What It Does Not Yet Cover

Desktop ingestion does not download attachments or index background file
caches. [Git sharing](git-archive-sharing.md) can back up media already
downloaded through the Slack API.

## Path Detection

Leave the desktop path blank to auto-detect a supported Slack Desktop install:

```toml
[slack.desktop]
enabled = true
path = ""
```

The supported default targets are:

```text
# macOS
~/Library/Containers/com.tinyspeck.slackmacgap/Data/Library/Application Support/Slack
~/Library/Application Support/Slack

# Linux
${XDG_CONFIG_HOME}/Slack
~/.config/Slack

# Windows source builds, in order
%LOCALAPPDATA%\Packages\com.tinyspeck.slackdesktop_8yrtsj140pw4g\LocalCache\Roaming\Slack
%LOCALAPPDATA%\Packages\91750D7E.Slack_8she8kybcnzg4\LocalCache\Roaming\Slack
%APPDATA%\Slack
```

Windows discovery selects the first directory with a Slack IndexedDB database, then one with a Local Storage database, then the first existing directory. Discovery looks for a nonempty LevelDB `CURRENT` file. Packaged installs take precedence because Slack can leave the old roaming folder behind after an MSIX migration.

Slacrawl reads one directory per profile. Windows can show Slack a combined view of the MSIX and roaming folders after migration. Files in the other folder are outside the selected snapshot, so recovery can be incomplete. If either environment variable is missing or relative, discovery uses the corresponding `AppData\Roaming` or `AppData\Local` folder under your profile.

If your Slack Desktop data lives elsewhere, set the path explicitly.

## One-Shot Desktop Sync

Use `desktop` or its alias `wiretap` for a single refresh.

```bash
slacrawl sync --source desktop
```

Ctrl-C cancels desktop sync, watch, and doctor, including a Node decoder that stops responding.

Before upgrading an older archive, stop writers and make a consistent SQLite
backup. Writable open upgrades the database to schema 9 even if sync later
fails. Downgrading to a build that cannot open schema 9 requires restoring
the backup. See [Archive Schema Upgrades](configuration.md#archive-schema-upgrades).

## Continuous Desktop Refresh

```bash
slacrawl watch --desktop-every 5m
```

This loop does not truncate the database. It repeatedly upserts desktop state and appends event history when a message snapshot changes, so unchanged refreshes do not amplify the archive. Desktop snapshots include reactions when supplied by the cache. A hidden tombstone records a deletion. See [event cleanup](retention.md#remove-repeated-events-without-purging-messages) for older archives. It refreshes every workspace in the signed-in desktop profile by default; pass `--workspace T01234567` to restrict each refresh to one workspace.

## Validation Commands

```bash
slacrawl doctor
slacrawl status
slacrawl channels
slacrawl users
slacrawl messages --limit 20
slacrawl sql "select entity_id, value from sync_state where source_name = 'desktop' order by entity_type, entity_id"
```

## Operational Notes

- Rich IndexedDB redux blob decoding uses `node` when available.
- If `node` is unavailable, desktop sync still runs, but decoded cached channel/user/message coverage will be reduced.
- IndexedDB redux blobs are decoded per blob across known framings: bare V8 wire format 15/16, Slack Snappy wrapping, historical split Blink/V8 headers, and the current Snappy + Blink v21 envelope. V8 v16 payloads use an explicit v16-to-v15 compatibility adaptation; unknown future versions are reported as unsupported and never relabeled.
- `doctor` reports IndexedDB blob totals, recognized candidates, decoded counts, detected V8 versions, and decode failures grouped by stage. Desktop sync fails rather than reporting success when every recognized candidate fails to decode.
- Desktop data is merged at lower precedence than API data.
- Re-running desktop sync is safe; canonical rows are upserted by Slack-native keys.
