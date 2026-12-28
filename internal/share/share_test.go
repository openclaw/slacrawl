package share

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/media"
	"github.com/openclaw/slacrawl/internal/store"
)

func TestExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	source := seedStore(t, filepath.Join(dir, "source.db"))

	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	require.Equal(t, 1, manifest.Version)
	require.NotEmpty(t, manifest.Tables)
	require.FileExists(t, filepath.Join(opts.RepoPath, ManifestName))

	reader := seedStore(t, filepath.Join(dir, "reader.db"))

	imported, err := Import(ctx, reader, opts)
	require.NoError(t, err)
	require.Equal(t, manifest.GeneratedAt.UTC().Format(time.RFC3339Nano), imported.GeneratedAt.UTC().Format(time.RFC3339Nano))

	rows, err := reader.Search(ctx, "", "archive", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "git backed archive works", rows[0].Text)
	heads, err := reader.QueryReadOnly(ctx, `select count(*) as count from message_event_heads`)
	require.NoError(t, err)
	require.Equal(t, int64(1), heads[0]["count"])
	parity, err := reader.QueryReadOnly(ctx, `
select count(*) as count
from messages m
join message_fts f
  on f.rowid = m.rowid and f.message_key = m.channel_id || '|' || m.ts
`)
	require.NoError(t, err)
	require.Equal(t, int64(1), parity[0]["count"])
}

func TestImportRollsBackWhenAtomicSearchIndexRebuildFails(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	// Make the snapshot newer than the local reader state so merge import has
	// a visible replacement to commit after the forced rollback is removed.
	require.NoError(t, source.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "git backed archive works", NormalizedText: "git backed archive works",
		SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: time.Now().UTC().Add(time.Hour),
	}, []store.Mention{{Type: "user", TargetID: "U1", DisplayText: "alice"}}))
	// Include a pending marker in the snapshot so the rebuild's final marker
	// deletion can be failed deterministically by the reader-side trigger.
	require.NoError(t, source.SetSyncState(ctx, "store", "search_index", "rowid_rebuild_pending", "1"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	readerPath := filepath.Join(dir, "reader.db")
	reader := seedStore(t, readerPath)
	now := time.Now().UTC()
	require.NoError(t, reader.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "reader state before import", NormalizedText: "reader state before import",
		SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: now,
	}, nil))
	_, err = reader.DB().ExecContext(ctx, `
create trigger reject_search_index_marker_clear
before delete on sync_state
when old.source_name = 'store'
  and old.entity_type = 'search_index'
  and old.entity_id = 'rowid_rebuild_pending'
begin
  select raise(abort, 'forced post-commit rebuild failure');
end;
`)
	require.NoError(t, err)

	_, err = Import(ctx, reader, opts)
	require.ErrorContains(t, err, "forced post-commit rebuild failure")
	var messages, ftsRows, pending int64
	require.NoError(t, reader.DB().QueryRow(`select count(*) from messages`).Scan(&messages))
	require.NoError(t, reader.DB().QueryRow(`select count(*) from message_fts`).Scan(&ftsRows))
	require.NoError(t, reader.DB().QueryRow(`
select count(*) from sync_state
where source_name = 'store'
  and entity_type = 'search_index'
  and entity_id = 'rowid_rebuild_pending'
`).Scan(&pending))
	require.Equal(t, int64(1), messages)
	require.Equal(t, int64(1), ftsRows)
	require.Zero(t, pending)
	rows, err := reader.Search(ctx, "", "reader state", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	_, err = reader.DB().ExecContext(ctx, `drop trigger reject_search_index_marker_clear`)
	require.NoError(t, err)

	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err = reader.Search(ctx, "", "archive", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	rows, err = reader.Search(ctx, "", "reader state", 10)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NoError(t, reader.DB().QueryRow(`select count(*) from message_fts`).Scan(&ftsRows))
	require.NoError(t, reader.DB().QueryRow(`
select count(*) from sync_state
where source_name = 'store'
  and entity_type = 'search_index'
  and entity_id = 'rowid_rebuild_pending'
`).Scan(&pending))
	require.Equal(t, int64(1), ftsRows)
	require.Zero(t, pending)
}

func TestImportMergesWithoutRemovingLocalRowsOrNewerTombstones(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	newer := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	_, err = reader.DB().ExecContext(ctx, `
update channels set is_archived = 1, updated_at = ? where id = 'C1';
update users set is_deleted = 1, updated_at = ? where id = 'U1';
update messages set deleted_ts = '124.000', updated_at = ? where channel_id = 'C1' and ts = '123.456';
`, newer, newer, newer)
	require.NoError(t, err)
	require.NoError(t, reader.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "999.000", WorkspaceID: "T1", UserID: "U1",
		Text: "local only", NormalizedText: "local only", SourceRank: 3,
		SourceName: "desktop-indexeddb", RawJSON: `{"text":"local only"}`, UpdatedAt: time.Now().UTC(),
	}, nil))
	require.NoError(t, reader.SetSyncState(ctx, "local", "cursor", "C1", "keep"))

	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err := reader.QueryReadOnly(ctx, `
select c.is_archived, u.is_deleted, coalesce(m.deleted_ts, '') as deleted_ts
from channels c join users u on u.workspace_id = c.workspace_id
join messages m on m.workspace_id = c.workspace_id
where c.id = 'C1' and u.id = 'U1' and m.channel_id = 'C1' and m.ts = '123.456'
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"is_archived": int64(1), "is_deleted": int64(1), "deleted_ts": "124.000"}}, rows)
	local, err := reader.QueryReadOnly(ctx, `select text from messages where channel_id = 'C1' and ts = '999.000'`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"text": "local only"}}, local)
	matches, err := reader.Search(ctx, "", "local only", 10)
	require.NoError(t, err)
	require.Len(t, matches, 1)
	state, err := reader.GetSyncState(ctx, "local", "cursor", "C1")
	require.NoError(t, err)
	require.Equal(t, "keep", state)
}

func TestImportRejectsCrossWorkspaceIdentityCollisions(t *testing.T) {
	ctx := context.Background()
	for _, table := range []string{"channels", "users"} {
		t.Run(table, func(t *testing.T) {
			dir := t.TempDir()
			source := seedStore(t, filepath.Join(dir, "source.db"))
			_, err := source.DB().ExecContext(ctx, `insert into workspaces (id, name, raw_json, updated_at) values ('T2', 'other', '{}', '2026-07-17T00:00:00Z')`)
			require.NoError(t, err)
			_, err = source.DB().ExecContext(ctx, "update "+table+" set workspace_id = 'T2' where id = ?", map[string]string{"channels": "C1", "users": "U1"}[table])
			require.NoError(t, err)
			opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
			_, err = Export(ctx, source, opts)
			require.NoError(t, err)

			destination := seedStore(t, filepath.Join(dir, "destination.db"))
			_, err = Import(ctx, destination, opts)
			require.ErrorContains(t, err, "workspace collision")
			rows, queryErr := destination.QueryReadOnly(ctx, "select workspace_id from "+table+" where id = '"+map[string]string{"channels": "C1", "users": "U1"}[table]+"'")
			require.NoError(t, queryErr)
			require.Equal(t, "T1", rows[0]["workspace_id"])
		})
	}
}

func TestImportRejectsMessageWorkspaceCollisionWithoutLocalChannel(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	_, err := source.DB().ExecContext(ctx, `
insert into workspaces (id, name, raw_json, updated_at) values ('T2', 'other', '{}', '2026-07-17T00:00:00Z');
update channels set workspace_id = 'T2' where id = 'C1';
update messages set workspace_id = 'T2', updated_at = '2026-07-17T00:00:01Z' where channel_id = 'C1' and ts = '123.456';
`)
	require.NoError(t, err)
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	_, err = destination.DB().ExecContext(ctx, `delete from channels where id = 'C1'`)
	require.NoError(t, err)
	_, err = Import(ctx, destination, opts)
	require.ErrorContains(t, err, "workspace collision")
	rows, queryErr := destination.QueryReadOnly(ctx, `select workspace_id from messages where channel_id = 'C1' and ts = '123.456'`)
	require.NoError(t, queryErr)
	require.Equal(t, "T1", rows[0]["workspace_id"])
}

func TestImportPreservesHigherPriorityMessageOnEqualTimestamp(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	updatedAt := time.Now().UTC().Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	require.NoError(t, source.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "lower priority", NormalizedText: "lower priority", SourceRank: 4,
		SourceName: "mcp", RawJSON: `{"source":"mcp"}`, UpdatedAt: updatedAt,
		Files: []store.MessageFile{{FileID: "F-low", Name: "lower.txt", RawJSON: `{}`}},
	}, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	require.NoError(t, destination.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "higher priority", NormalizedText: "higher priority", SourceRank: 1,
		SourceName: "api-user", RawJSON: `{"source":"api"}`, UpdatedAt: updatedAt,
	}, nil))
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	events, err := destination.QueryReadOnly(ctx, `select count(*) as count from message_events where channel_id = 'C1' and ts = '123.456' and source_name = 'mcp'`)
	require.NoError(t, err)
	require.Equal(t, int64(1), events[0]["count"])
	_, err = source.DB().ExecContext(ctx, `update messages set source_rank = 1 where channel_id = 'C1' and ts = '123.456'`)
	require.NoError(t, err)
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	_, err = source.DB().ExecContext(ctx, `update messages set deleted_ts = '124.000', source_rank = 4 where channel_id = 'C1' and ts = '123.456'`)
	require.NoError(t, err)
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select text, source_rank, coalesce(deleted_ts, '') as deleted_ts,
       (select count(*) from message_files where file_id = 'F-low') as low_files
from messages where channel_id = 'C1' and ts = '123.456'
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"text": "higher priority", "source_rank": int64(1), "deleted_ts": "", "low_files": int64(0)}}, rows)
}

func TestImportDoesNotCrossLocalRetentionFloor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	old := time.Unix(123, 456000000).UTC()
	require.NoError(t, source.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "purged archive", NormalizedText: "purged archive", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: old,
		Files: []store.MessageFile{{FileID: "F1", Name: "purged.txt", RawJSON: `{}`}},
	}, []store.Mention{{Type: "user", TargetID: "U1"}}))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	destination, err := store.Open(filepath.Join(dir, "destination.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	require.NoError(t, destination.SetSyncState(ctx, "retention", "channel_floor", "T1|C1", "200.000000"))
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select (select count(*) from messages) as messages,
       (select count(*) from message_files) as files,
       (select count(*) from message_mentions) as mentions,
       (select count(*) from message_events) as events
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"messages": int64(0), "files": int64(0), "mentions": int64(0), "events": int64(0)}}, rows)
	matches, err := destination.Search(ctx, "", "purged", 10)
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestImportRejectsUnseenChildrenBehindNewerParentTombstone(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	base := time.Now().UTC().Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	require.NoError(t, source.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "stale", NormalizedText: "stale", SourceRank: 2, SourceName: "api-bot",
		RawJSON: `{}`, UpdatedAt: base,
		Files: []store.MessageFile{{FileID: "F-never-local", Name: "secret.txt", RawJSON: `{}`}},
	}, []store.Mention{{Type: "user", TargetID: "U-never-local"}}))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	require.NoError(t, destination.MarkMessageDeleted(ctx, store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", DeletedTS: "124.000",
		SourceRank: 2, SourceName: "api-bot", RawJSON: `{"deleted":true}`, UpdatedAt: base.Add(time.Second),
	}, nil))
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select (select count(*) from message_files where file_id = 'F-never-local') as files,
       (select count(*) from message_mentions where target_id = 'U-never-local') as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(0), "mentions": int64(0)}}, rows)
}

func TestImportPreservesEqualVersionSubordinateTombstones(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	message := store.Message{
		ChannelID: "C1", TS: "600.000", WorkspaceID: "T1", UserID: "U1",
		Text: "deleted children", NormalizedText: "deleted children", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: now,
		Files: []store.MessageFile{{FileID: "F-deleted", Name: "deleted.txt", RawJSON: `{}`}},
	}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{{Type: "user", TargetID: "U-deleted"}}))
	message.DeletedTS = "601.000"
	message.UpdatedAt = now.Add(time.Second)
	require.NoError(t, source.MarkMessageDeleted(ctx, message, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	destination, err := store.Open(filepath.Join(dir, "destination.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select (select count(*) from message_files where file_id = 'F-deleted' and deleted_at is not null and deletion_source = 'api-bot') as files,
       (select count(*) from message_mentions where target_id = 'U-deleted' and deleted_at is not null and deletion_source = 'api-bot') as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(1), "mentions": int64(1)}}, rows)
}

func TestImportRejectsUnseenChildrenBehindNewerActiveParent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	base := time.Now().UTC().Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	message := store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "stale child", NormalizedText: "stale child", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{"version":"old"}`, UpdatedAt: base,
		Files: []store.MessageFile{{FileID: "F-stale", Name: "stale-secret.txt", RawJSON: `{}`}},
	}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{{Type: "user", TargetID: "U-stale"}}))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	message.Text = "new canonical"
	message.NormalizedText = "new canonical"
	message.RawJSON = `{"version":"new"}`
	message.UpdatedAt = base.Add(time.Second)
	message.Files = nil
	require.NoError(t, destination.UpsertMessage(ctx, message, nil))
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select (select count(*) from message_files where file_id = 'F-stale') as files,
       (select count(*) from message_mentions where target_id = 'U-stale') as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(0), "mentions": int64(0)}}, rows)
	matches, err := destination.Search(ctx, "", "stale", 10)
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestRestoreExactlyReplacesSnapshotTables(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	require.NoError(t, reader.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "999.000", WorkspaceID: "T1", Text: "local only",
		NormalizedText: "local only", SourceRank: 3, SourceName: "desktop-indexeddb",
		RawJSON: `{}`, UpdatedAt: time.Now().UTC(),
	}, nil))
	_, err = reader.DB().ExecContext(ctx, `update users set is_deleted = 1 where id = 'U1'`)
	require.NoError(t, err)

	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	rows, err := reader.QueryReadOnly(ctx, `select count(*) as count from messages where channel_id = 'C1' and ts = '999.000'`)
	require.NoError(t, err)
	require.Equal(t, int64(0), rows[0]["count"])
	rows, err = reader.QueryReadOnly(ctx, `select is_deleted from users where id = 'U1'`)
	require.NoError(t, err)
	require.Equal(t, int64(0), rows[0]["is_deleted"])
}

func TestImportMergesVersionedSubordinateTombstonesAndResurrections(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	reader, err := store.Open(filepath.Join(dir, "reader.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	base := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	message := store.Message{
		ChannelID: "C1", TS: "200.000", WorkspaceID: "T1", UserID: "U1",
		Text: "versioned", NormalizedText: "versioned", SourceRank: 2, SourceName: "api-bot",
		RawJSON: `{}`, UpdatedAt: base,
		Files: []store.MessageFile{{FileID: "F1", Name: "one.txt", RawJSON: `{}`}},
	}
	mention := store.Mention{Type: "user", TargetID: "U1", DisplayText: "alice"}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{mention}))
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)

	message.UpdatedAt = base.Add(time.Second)
	message.Files = []store.MessageFile{}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{}))
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err := reader.QueryReadOnly(ctx, `
select (select count(*) from message_files where channel_id = 'C1' and ts = '200.000' and deleted_at is not null) as files,
       (select count(*) from message_mentions where channel_id = 'C1' and ts = '200.000' and deleted_at is not null) as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(1), "mentions": int64(1)}}, rows)
	matches, err := reader.Search(ctx, "", "one", 10)
	require.NoError(t, err)
	require.Empty(t, matches)

	message.UpdatedAt = base.Add(2 * time.Second)
	message.Files = []store.MessageFile{{FileID: "F1", Name: "one.txt", RawJSON: `{}`}}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{mention}))
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err = reader.QueryReadOnly(ctx, `
select (select count(*) from message_files where channel_id = 'C1' and ts = '200.000' and deleted_at is null) as files,
       (select count(*) from message_mentions where channel_id = 'C1' and ts = '200.000' and deleted_at is null) as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(1), "mentions": int64(1)}}, rows)
	matches, err = reader.Search(ctx, "", "one", 10)
	require.NoError(t, err)
	require.Len(t, matches, 1)
}

func TestImportRebuildsMessageEventHeadsFromMergedHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	message := store.Message{
		ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", UserID: "U1",
		Text: "new", NormalizedText: "new", SourceRank: 2, SourceName: "api-bot",
		RawJSON: `{"version":"new"}`, UpdatedAt: time.Now().UTC().Add(time.Hour),
	}
	require.NoError(t, source.UpsertMessage(ctx, message, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err := reader.QueryReadOnly(ctx, `select payload_json from message_event_heads where channel_id = 'C1' and ts = '123.456' and event_type = 'message' and source_name = 'api-bot'`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"payload_json": `{"version":"new"}`}}, rows)

	message.Text = "reverted"
	message.NormalizedText = "reverted"
	message.RawJSON = `{}`
	message.UpdatedAt = message.UpdatedAt.Add(time.Second)
	require.NoError(t, reader.UpsertMessage(ctx, message, nil))
	rows, err = reader.QueryReadOnly(ctx, `select payload_json from message_events where channel_id = 'C1' and ts = '123.456' order by created_at, id`)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	require.Equal(t, `{}`, rows[3]["payload_json"])
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	rows, err = reader.QueryReadOnly(ctx, `select payload_json from message_events where channel_id = 'C1' and ts = '123.456' order by created_at, id`)
	require.NoError(t, err)
	require.Len(t, rows, 4)
}

func TestImportPreservesCompactedNewerEventHead(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	_, err := source.DB().ExecContext(ctx, `
delete from message_events;
insert into message_events (channel_id, ts, event_type, source_name, payload_json, created_at)
values ('C1', '123.456', 'message', 'api-bot', '{"stale":true}', '2020-01-01T00:00:00Z');
update messages set raw_json = '{"stale":true}', updated_at = '2020-01-01T00:00:00Z'
where channel_id = 'C1' and ts = '123.456';
`)
	require.NoError(t, err)
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	_, err = destination.DB().ExecContext(ctx, `delete from message_events`)
	require.NoError(t, err)
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `select payload_json from message_event_heads where channel_id = 'C1' and ts = '123.456' and event_type = 'message' and source_name = 'api-bot'`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"payload_json": `{}`}}, rows)
}

func TestImportPreservesAmbiguousCompactedEventHeadAcrossPayloadReversion(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	_, err := source.DB().ExecContext(ctx, `
insert into message_events (channel_id, ts, event_type, source_name, payload_json, created_at) values
  ('C1', '123.456', 'message_changed', 'api-bot', '{"state":"A"}', '2026-07-17T00:00:00Z'),
  ('C1', '123.456', 'message_changed', 'api-bot', '{"state":"B"}', '2026-07-17T00:00:01Z');
insert into message_event_heads (channel_id, ts, event_type, source_name, payload_json)
values ('C1', '123.456', 'message_changed', 'api-bot', '{"state":"B"}')
on conflict(channel_id, ts, event_type, source_name) do update set payload_json = excluded.payload_json;
`)
	require.NoError(t, err)
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	_, err = destination.DB().ExecContext(ctx, `
delete from message_events where channel_id = 'C1' and ts = '123.456';
insert into message_event_heads (channel_id, ts, event_type, source_name, payload_json)
values ('C1', '123.456', 'message_changed', 'api-bot', '{"state":"A"}')
on conflict(channel_id, ts, event_type, source_name) do update set payload_json = excluded.payload_json;
`)
	require.NoError(t, err)
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `select payload_json from message_event_heads where channel_id = 'C1' and ts = '123.456' and event_type = 'message_changed' and source_name = 'api-bot'`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"payload_json": `{"state":"A"}`}}, rows)
}

func TestCompareSnapshotTimesPreservesNanosecondsAndOffsets(t *testing.T) {
	require.Equal(t, -1, store.CompareDBTimes(" legacy-a", "legacy-b "))
	require.Equal(t, -1, store.CompareDBTimes("2026-07-17T12:00:00.000000100Z", "2026-07-17T12:00:00.000000200Z"))
	require.Equal(t, 1, store.CompareDBTimes("2026-07-17T05:00:00.000000300-07:00", "2026-07-17T12:00:00.000000200Z"))
	require.Zero(t, store.CompareDBTimes("2026-07-17T05:00:00-07:00", "2026-07-17T12:00:00Z"))
}

func TestRestorePreservesDistinctLegacyMessageEvents(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	table := snapshotTable(t, manifest, "message_events")
	events := historySnapshotRows(t, opts.RepoPath, *table)
	require.Len(t, events, 1)
	delete(events[0], "event_key")
	duplicate := maps.Clone(events[0])
	duplicate["id"] = 999
	table.Columns = slices.DeleteFunc(table.Columns, func(c string) bool { return c == "event_key" })
	table.Rows = 2
	writeSnapshotShard(t, opts.RepoPath, table.Files[0], append(events, duplicate))
	writeManifest(t, opts.RepoPath, manifest)

	destination, err := store.Open(filepath.Join(dir, "destination.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	_, err = Restore(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `select count(*) as count, min(id) as min_id from message_events`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"count": int64(2), "min_id": int64(1)}}, rows)
}

func TestLegacySnapshotBackfillsDeletedSubordinates(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	now := time.Now().UTC().Add(time.Hour)
	message := store.Message{
		ChannelID: "C1", TS: "300.000", WorkspaceID: "T1", UserID: "U1",
		Text: "deleted legacy", NormalizedText: "deleted legacy", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: now,
		Files: []store.MessageFile{{FileID: "F-legacy", Name: "confidential.txt", RawJSON: `{}`}},
	}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{{Type: "user", TargetID: "U1"}}))
	message.DeletedTS = "301.000"
	message.UpdatedAt = now.Add(time.Second)
	require.NoError(t, source.MarkMessageDeleted(ctx, message, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	dropSnapshotColumns(t, opts.RepoPath, snapshotTable(t, manifest, "message_files"), "deleted_at", "deletion_source", "deletion_reason")
	dropSnapshotColumns(t, opts.RepoPath, snapshotTable(t, manifest, "message_mentions"), "deleted_at", "deletion_source", "deletion_reason", "updated_at")
	writeManifest(t, opts.RepoPath, manifest)

	destination, err := store.Open(filepath.Join(dir, "destination.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	_, err = Restore(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select (select count(*) from message_files where file_id = 'F-legacy' and deletion_reason = 'parent_message_deleted') as files,
       (select count(*) from message_mentions where channel_id = 'C1' and ts = '300.000' and deletion_reason = 'parent_message_deleted') as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(1), "mentions": int64(1)}}, rows)
	matches, err := destination.Search(ctx, "", "confidential", 10)
	require.NoError(t, err)
	require.Empty(t, matches)

	mergeDestination, err := store.Open(filepath.Join(dir, "merge-destination.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, mergeDestination.Close()) }()
	_, err = Import(ctx, mergeDestination, opts)
	require.NoError(t, err)
	rows, err = mergeDestination.QueryReadOnly(ctx, `
select (select count(*) from message_files where file_id = 'F-legacy' and deletion_reason = 'parent_message_deleted' and deletion_source = 'api-bot') as files,
       (select count(*) from message_mentions where channel_id = 'C1' and ts = '300.000' and deletion_reason = 'parent_message_deleted' and deletion_source = 'api-bot') as mentions
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"files": int64(1), "mentions": int64(1)}}, rows)
	matches, err = mergeDestination.Search(ctx, "", "confidential", 10)
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestImportVersionsLegacyMentionsFromParent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	base := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	message := store.Message{
		ChannelID: "C1", TS: "400.000", WorkspaceID: "T1", UserID: "U1",
		Text: "active mention", NormalizedText: "active mention", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: base.Add(2 * time.Second),
	}
	mention := store.Mention{Type: "user", TargetID: "U1"}
	require.NoError(t, source.UpsertMessage(ctx, message, []store.Mention{mention}))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	dropSnapshotColumns(t, opts.RepoPath, snapshotTable(t, manifest, "message_mentions"), "deleted_at", "deletion_source", "deletion_reason", "updated_at")
	writeManifest(t, opts.RepoPath, manifest)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	message.UpdatedAt = base
	require.NoError(t, destination.UpsertMessage(ctx, message, []store.Mention{mention}))
	message.UpdatedAt = base.Add(time.Second)
	require.NoError(t, destination.UpsertMessage(ctx, message, []store.Mention{}))
	_, err = Import(ctx, destination, opts)
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `select count(*) as count from message_mentions where channel_id = 'C1' and ts = '400.000' and deleted_at is null`)
	require.NoError(t, err)
	require.Equal(t, int64(1), rows[0]["count"])
}

func copySnapshot(t *testing.T, original Options) (Options, Manifest) {
	t.Helper()
	opts := Options{RepoPath: t.TempDir()}
	require.NoError(t, os.CopyFS(filepath.Join(opts.RepoPath, "tables"), os.DirFS(filepath.Join(original.RepoPath, "tables"))))
	manifest, err := ReadManifest(original.RepoPath)
	require.NoError(t, err)
	return opts, manifest
}

func TestImportRejectsInvalidManifest(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, want string
		edit       func(*Manifest, *TableManifest)
	}{
		{"missing", "manifest missing table", func(m *Manifest, _ *TableManifest) { m.Tables = m.Tables[:1] }},
		{"duplicate", "duplicate table", func(m *Manifest, msg *TableManifest) { m.Tables = append(m.Tables, *msg) }},
		{"count", "row count mismatch", func(_ *Manifest, msg *TableManifest) { msg.Rows++ }},
		{"escape", "path escapes share repo", func(_ *Manifest, msg *TableManifest) { msg.Files = []string{"../outside.jsonl.gz"} }},
		{"duplicate column", "columns mismatch", func(_ *Manifest, msg *TableManifest) { msg.Columns = append(msg.Columns, msg.Columns[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copyOpts, manifest := copySnapshot(t, opts)
			tc.edit(&manifest, snapshotTable(t, manifest, "messages"))
			writeManifest(t, copyOpts.RepoPath, manifest)
			reader := seedStore(t, filepath.Join(t.TempDir(), "reader.db"))
			_, err := Import(ctx, reader, copyOpts)
			require.ErrorContains(t, err, tc.want)
			assertArchiveStillPresent(t, ctx, reader)
		})
	}
}

func TestImportRejectsSymlinkedManifestTableDir(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)

	outside := filepath.Join(dir, "outside-messages")
	require.NoError(t, os.MkdirAll(outside, 0o750))
	tableDir := filepath.Join(opts.RepoPath, "tables", "messages")
	require.NoError(t, os.RemoveAll(tableDir))
	if err := os.Symlink(outside, tableDir); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	reader := seedStore(t, filepath.Join(dir, "reader.db"))

	_, err = Import(ctx, reader, opts)
	require.ErrorContains(t, err, "path escapes share repo")
	assertArchiveStillPresent(t, ctx, reader)
}

func TestPullPreservesLocalCommitsAheadOfOrigin(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	remoteWork := filepath.Join(dir, "remote-work")
	remoteRepo := filepath.Join(dir, "remote.git")
	shareRepo := filepath.Join(dir, "share")

	require.NoError(t, testGitRun(ctx, "", "init", "-b", "main", remoteWork))
	require.NoError(t, os.WriteFile(filepath.Join(remoteWork, "manifest.json"), []byte("{}\n"), 0o600))
	testGitCommit(t, ctx, remoteWork, "seed")
	require.NoError(t, testGitRun(ctx, "", "clone", "--bare", remoteWork, remoteRepo))

	opts := Options{RepoPath: shareRepo, Remote: remoteRepo, Branch: "main"}
	require.NoError(t, Pull(ctx, opts))
	require.NoError(t, os.WriteFile(filepath.Join(shareRepo, "local.txt"), []byte("local\n"), 0o600))
	testGitCommit(t, ctx, shareRepo, "local")
	localHead, err := testGitOutput(ctx, shareRepo, "rev-parse", "HEAD")
	require.NoError(t, err)
	originHead, err := testGitOutput(ctx, shareRepo, "rev-parse", "origin/main")
	require.NoError(t, err)
	require.NotEqual(t, strings.TrimSpace(originHead), strings.TrimSpace(localHead))

	require.NoError(t, Pull(ctx, opts))
	afterHead, err := testGitOutput(ctx, shareRepo, "rev-parse", "HEAD")
	require.NoError(t, err)
	require.Equal(t, strings.TrimSpace(localHead), strings.TrimSpace(afterHead))
}

func TestPullInitializesRequestedRemoteBranchOnClone(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	remoteWork := filepath.Join(dir, "remote-work")
	remoteRepo := filepath.Join(dir, "remote.git")
	shareRepo := filepath.Join(dir, "share")

	require.NoError(t, testGitRun(ctx, "", "init", "-b", "main", remoteWork))
	require.NoError(t, os.WriteFile(filepath.Join(remoteWork, "manifest.json"), []byte("release\n"), 0o600))
	testGitCommit(t, ctx, remoteWork, "release")
	require.NoError(t, testGitRun(ctx, remoteWork, "branch", "release"))
	require.NoError(t, os.WriteFile(filepath.Join(remoteWork, "manifest.json"), []byte("main\n"), 0o600))
	testGitCommit(t, ctx, remoteWork, "main")
	require.NoError(t, testGitRun(ctx, "", "clone", "--bare", remoteWork, remoteRepo))

	opts := Options{RepoPath: shareRepo, Remote: remoteRepo, Branch: "release"}
	require.NoError(t, Pull(ctx, opts))
	body, err := os.ReadFile(filepath.Join(shareRepo, "manifest.json"))
	require.NoError(t, err)
	require.Equal(t, "release\n", string(body))
}

func TestImportIfChangedSkipsCurrentManifest(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	source := seedStore(t, filepath.Join(dir, "source.db"))

	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)

	reader, err := store.Open(filepath.Join(dir, "reader.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	imported, changed, err := ImportIfChanged(ctx, reader, opts)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, manifest.GeneratedAt.UTC().Format(time.RFC3339Nano), imported.GeneratedAt.UTC().Format(time.RFC3339Nano))

	_, changed, err = ImportIfChanged(ctx, reader, opts)
	require.NoError(t, err)
	require.False(t, changed)
}

func TestImportAtRestoresTaggedSnapshotWithoutMovingCheckout(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))

	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main", Tag: "snapshot-old"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)
	committed, err := Commit(ctx, opts, "old snapshot")
	require.NoError(t, err)
	require.True(t, committed)
	tag, err := CreateImmutableTag(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, "snapshot-old", tag)

	_, err = source.DB().ExecContext(ctx, `update messages set text = 'new snapshot', normalized_text = 'new snapshot'`)
	require.NoError(t, err)
	opts.Tag = ""
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	committed, err = Commit(ctx, opts, "new snapshot")
	require.NoError(t, err)
	require.True(t, committed)
	headBefore, err := testGitOutput(ctx, opts.RepoPath, "rev-parse", "HEAD")
	require.NoError(t, err)

	reader, err := store.Open(filepath.Join(dir, "reader.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	manifest, err := RestoreAt(ctx, reader, opts, "snapshot-old")
	require.NoError(t, err)
	require.False(t, manifest.GeneratedAt.IsZero())
	rows, err := reader.Search(ctx, "", "archive", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "git backed archive works", rows[0].Text)
	headAfter, err := testGitOutput(ctx, opts.RepoPath, "rev-parse", "HEAD")
	require.NoError(t, err)
	require.Equal(t, strings.TrimSpace(headBefore), strings.TrimSpace(headAfter))
}

func TestExportImportRestoresMediaFiles(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cacheDir := filepath.Join(dir, "cache")
	body := []byte("cached file")
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	mediaPath := "files/" + hash[:2] + "/" + hash + "-incident.txt"
	fullPath, err := media.LocalPath(cacheDir, mediaPath)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(fullPath), 0o750))
	require.NoError(t, os.WriteFile(fullPath, body, 0o600))

	source := seedStore(t, filepath.Join(dir, "source.db"))
	require.NoError(t, source.UpsertChannel(ctx, store.Channel{
		ID:          "C1",
		WorkspaceID: "T1",
		Name:        "general",
		Kind:        "desktop_channel",
		RawJSON:     "{}",
		UpdatedAt:   time.Now().UTC(),
	}))
	require.NoError(t, source.UpsertMessage(ctx, store.Message{
		ChannelID:      "C1",
		TS:             "123.789",
		WorkspaceID:    "T1",
		UserID:         "U1",
		Text:           "media backup",
		NormalizedText: "media backup incident.txt",
		SourceRank:     2,
		SourceName:     "api-bot",
		RawJSON:        "{}",
		UpdatedAt:      time.Now().UTC(),
		Files: []store.MessageFile{{
			FileID:        "F1",
			Name:          "incident.txt",
			Mimetype:      "text/plain",
			MediaPath:     mediaPath,
			ContentSHA256: hash,
			ContentSize:   int64(len(body)),
			FetchStatus:   "fetched",
			RawJSON:       "{}",
		}},
	}, nil))

	opts := Options{RepoPath: filepath.Join(dir, "share"), CacheDir: cacheDir, Branch: "main", IncludeMedia: true}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	require.NotNil(t, manifest.Media)
	require.Len(t, manifest.Media.Items, 1)
	require.FileExists(t, filepath.Join(opts.RepoPath, filepath.FromSlash(manifest.Media.Items[0].Path)))

	reader, err := store.Open(filepath.Join(dir, "reader.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	dstCache := filepath.Join(dir, "dst-cache")
	imported, err := Import(ctx, reader, Options{RepoPath: opts.RepoPath, CacheDir: dstCache, Branch: "main", IncludeMedia: false})
	require.NoError(t, err)
	require.NotNil(t, imported.Media)
	rows, err := reader.Files(ctx, store.FileListOptions{FileID: "F1"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Empty(t, rows[0].MediaPath)

	imported, changed, err := ImportIfChanged(ctx, reader, Options{RepoPath: opts.RepoPath, CacheDir: dstCache, Branch: "main", IncludeMedia: true})
	require.NoError(t, err)
	require.False(t, changed)
	require.NotNil(t, imported.Media)
	rows, err = reader.Files(ctx, store.FileListOptions{FileID: "F1"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, mediaPath, rows[0].MediaPath)
	dstPath, err := media.LocalPath(dstCache, mediaPath)
	require.NoError(t, err)
	require.FileExists(t, dstPath)

	locked := make(chan struct{})
	release := make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- media.WithCacheLock(ctx, dstCache, func() error {
			close(locked)
			<-release
			return nil
		})
	}()
	<-locked
	waitCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, _, err = ImportIfChanged(waitCtx, reader, Options{
		RepoPath: opts.RepoPath, CacheDir: dstCache, Branch: "main", IncludeMedia: true,
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)
	require.NoError(t, <-lockDone)
}

func TestMergeClearsUnmanifestedIncomingMediaAndPreservesLocalCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	base := time.Now().UTC().Truncate(time.Second)
	source := seedStore(t, filepath.Join(dir, "source.db"))
	message := store.Message{
		ChannelID: "C1", TS: "500.000", WorkspaceID: "T1", UserID: "U1",
		Text: "shared media", NormalizedText: "shared media", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: base.Add(time.Second),
		Files: []store.MessageFile{{
			FileID: "F-shared", Name: "shared.txt", MediaPath: "files/source-only.txt",
			ContentSHA256: "source-hash", ContentSize: 20, FetchStatus: "fetched", RawJSON: `{}`,
		}},
	}
	require.NoError(t, source.UpsertMessage(ctx, message, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	manifest, err := Export(ctx, source, opts)
	require.NoError(t, err)
	require.Nil(t, manifest.Media)

	destination := seedStore(t, filepath.Join(dir, "destination.db"))
	message.UpdatedAt = base
	message.Files[0].MediaPath = "files/local-cache.txt"
	message.Files[0].ContentSHA256 = "local-hash"
	message.Files[0].ContentSize = 10
	require.NoError(t, destination.UpsertMessage(ctx, message, nil))
	require.NoError(t, destination.UpsertMessage(ctx, store.Message{
		ChannelID: "C1", TS: "501.000", WorkspaceID: "T1", UserID: "U1",
		Text: "local media", NormalizedText: "local media", SourceRank: 2,
		SourceName: "api-bot", RawJSON: `{}`, UpdatedAt: base,
		Files: []store.MessageFile{{
			FileID: "F-local", Name: "local.txt", MediaPath: "files/local-only.txt",
			ContentSHA256: "local-only-hash", ContentSize: 30, FetchStatus: "fetched", RawJSON: `{}`,
		}},
	}, nil))

	_, err = Import(ctx, destination, Options{RepoPath: opts.RepoPath, CacheDir: filepath.Join(dir, "cache"), Branch: "main", IncludeMedia: true})
	require.NoError(t, err)
	rows, err := destination.QueryReadOnly(ctx, `
select file_id, coalesce(media_path, '') as media_path, coalesce(content_sha256, '') as content_sha256
from message_files
where file_id in ('F-shared', 'F-local')
order by file_id
`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{
		{"file_id": "F-local", "media_path": "files/local-only.txt", "content_sha256": "local-only-hash"},
		{"file_id": "F-shared", "media_path": "files/local-cache.txt", "content_sha256": "local-hash"},
	}, rows)
}

func TestNeedsImportUsesLastImportTime(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := seedStore(t, filepath.Join(dir, "source.db"))

	require.True(t, NeedsImport(ctx, s, time.Hour))

	require.NoError(t, s.SetSyncState(ctx, importSyncSource, importSyncEntityType, lastImportEntityID, time.Now().UTC().Format(time.RFC3339Nano)))
	require.False(t, NeedsImport(ctx, s, time.Hour))
	require.NoError(t, s.SetSyncState(ctx, importSyncSource, importSyncEntityType, lastImportEntityID, time.Now().UTC().Add(-2*time.Hour).Format(time.RFC3339Nano)))
	require.True(t, NeedsImport(ctx, s, time.Hour))
}

func TestHistoryCheckpointsStayLocalOnExport(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprintf("mixed=%t", mixed), func(t *testing.T) {
			ctx := context.Background()
			source := seedStore(t, filepath.Join(t.TempDir(), "source.db"))
			_, err := source.DB().Exec(`delete from sync_state`)
			require.NoError(t, err)
			for _, sourceName := range []string{"api-bot", "api-user"} {
				require.NoError(t, source.SetSyncState(ctx, sourceName, "history_coverage_v1", "opaque", "{not json"))
			}
			var expected []map[string]any
			if mixed {
				for _, row := range []map[string]any{
					historySnapshotRow("API-BOT", "history_coverage_v1", "case", "keep"),
					historySnapshotRow("api-bot ", "history_coverage_v1", "space", "keep"),
					historySnapshotRow("api-user", "history_coverage_v1 ", "space", "keep"),
					historySnapshotRow("api-bot", "history_coverage_v2", "future", "keep"),
					historySnapshotRow("mcp", "history_coverage_v1", "connector", "keep"),
					historySnapshotRow("provider:test", "cursor", "provider", "keep"),
					historySnapshotRow("retention", "channel_floor", "T1|C1", "100"),
				} {
					_, err := source.DB().Exec(`insert into sync_state values (?, ?, ?, ?, ?)`,
						row["source_name"], row["entity_type"], row["entity_id"], row["value"], row["updated_at"])
					require.NoError(t, err)
					expected = append(expected, row)
				}
			}
			before, err := source.QueryReadOnly(ctx, `select * from sync_state order by source_name,entity_type,entity_id`)
			require.NoError(t, err)
			opts := Options{RepoPath: filepath.Join(t.TempDir(), "share")}
			manifest, err := Export(ctx, source, opts)
			require.NoError(t, err)
			require.Equal(t, 1, manifest.Version)
			for _, table := range manifest.Tables {
				if table.Name != "sync_state" {
					continue
				}
				require.Equal(t, []string{"source_name", "entity_type", "entity_id", "value", "updated_at"}, table.Columns)
				require.NotEmpty(t, table.Files)
				require.Empty(t, table.File)
				require.Regexp(t, `^tables/sync_state/[0-9]{6}\.jsonl\.gz$`, table.Files[0])
				records := historySnapshotRows(t, opts.RepoPath, table)
				require.Equal(t, len(records), table.Rows)
				require.Equal(t, len(expected), table.Rows)
				require.ElementsMatch(t, expected, records)
			}
			after, err := source.QueryReadOnly(ctx, `select * from sync_state order by source_name,entity_type,entity_id`)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestHistoryCheckpointsIgnoredByMergeAndRestore(t *testing.T) {
	for _, restore := range []bool{false, true} {
		for _, legacy := range []bool{false, true} {
			t.Run(fmt.Sprintf("restore=%t/legacy=%t", restore, legacy), func(t *testing.T) {
				ctx := context.Background()
				source := seedStore(t, filepath.Join(t.TempDir(), "source.db"))
				opts := Options{RepoPath: filepath.Join(t.TempDir(), "share")}
				manifest, err := Export(ctx, source, opts)
				require.NoError(t, err)
				incoming := []map[string]any{
					historySnapshotRow("api-bot", "history_coverage_v1", "same", "foreign"),
					historySnapshotRow("api-user", "history_coverage_v1", "absent", "foreign"),
					historySnapshotRow("api-bot", "history_coverage_v1", "malformed key", "{not json"),
					historySnapshotRow("mcp", "history_coverage_v1", "connector", "foreign"),
					historySnapshotRow("provider:test", "cursor", "cursor", "foreign"),
					historySnapshotRow("api-bot", "history_coverage_v2", "future", "foreign"),
					historySnapshotRow("api-user ", "history_coverage_v1", "near", "foreign"),
					historySnapshotRow("retention", "channel_floor", "T1|C1", "100"),
					historySnapshotRow("retention", "channel_seed", "T1|C1", "1"),
				}
				writeHistorySnapshot(t, opts.RepoPath, &manifest, incoming, legacy)
				reader := seedStore(t, filepath.Join(t.TempDir(), "reader.db"))
				require.NoError(t, reader.SetSyncState(ctx, "api-bot", "history_coverage_v1", "same", "local"))
				require.NoError(t, reader.SetSyncState(ctx, "api-user", "history_coverage_v1", "local-only", "pending"))
				require.NoError(t, reader.SetSyncState(ctx, "provider:test", "cursor", "cursor", "local"))
				importer := Import
				if restore {
					importer = Restore
				}
				_, err = importer(ctx, reader, opts)
				require.NoError(t, err)
				targeted, err := reader.QueryReadOnly(ctx, `select source_name,entity_id,value from sync_state where entity_type = 'history_coverage_v1' and source_name in ('api-bot','api-user') order by source_name,entity_id`)
				require.NoError(t, err)
				if restore {
					require.Empty(t, targeted)
				} else {
					require.Equal(t, []map[string]any{
						{"source_name": "api-bot", "entity_id": "same", "value": "local"},
						{"source_name": "api-user", "entity_id": "local-only", "value": "pending"},
					}, targeted)
				}
				for _, row := range incoming[3:] {
					value, err := reader.GetSyncState(ctx, row["source_name"].(string), row["entity_type"].(string), row["entity_id"].(string))
					require.NoError(t, err)
					expected := row["value"]
					if !restore && row["source_name"] == "provider:test" {
						expected = "local"
					}
					require.Equal(t, expected, value)
				}
				assertArchiveStillPresent(t, ctx, reader)
			})
		}
	}
}

func TestHistoryCheckpointImportFailuresRollBackAndRetry(t *testing.T) {
	ctx := t.Context()
	source := seedStore(t, filepath.Join(t.TempDir(), "source.db"))
	_, err := source.DB().Exec(`update messages set text='incoming replacement', normalized_text='incoming replacement', updated_at='2099-01-01T00:00:00Z'`)
	require.NoError(t, err)
	original := Options{RepoPath: filepath.Join(t.TempDir(), "share")}
	_, err = Export(ctx, source, original)
	require.NoError(t, err)
	cases := []string{"count", "malformed-json", "truncated-gzip"}
	for _, field := range []string{"source_name", "entity_type", "entity_id", "value", "updated_at"} {
		for _, invalid := range []string{"missing", "null", "object", "array"} {
			cases = append(cases, field+"/"+invalid)
		}
	}
	for _, restore := range []bool{false, true} {
		for _, failure := range cases {
			t.Run(fmt.Sprintf("restore=%t/%s", restore, failure), func(t *testing.T) {
				opts, manifest := copySnapshot(t, original)
				row := historySnapshotRow("api-bot", "history_coverage_v1", "same", "foreign")
				parts := strings.Split(failure, "/")
				if len(parts) == 2 {
					switch parts[1] {
					case "missing":
						delete(row, parts[0])
					case "null":
						row[parts[0]] = nil
					case "object":
						row[parts[0]] = map[string]any{"unsupported": true}
					case "array":
						row[parts[0]] = []any{"unsupported"}
					}
				}
				file := writeHistorySnapshot(t, opts.RepoPath, &manifest, []map[string]any{row}, false)
				switch failure {
				case "count":
					snapshotTable(t, manifest, "sync_state").Rows++
					writeManifest(t, opts.RepoPath, manifest)
				case "malformed-json":
					var buf bytes.Buffer
					gz := gzip.NewWriter(&buf)
					require.NoError(t, json.NewEncoder(gz).Encode(row))
					_, err := gz.Write([]byte("{"))
					require.NoError(t, err)
					require.NoError(t, gz.Close())
					require.NoError(t, os.WriteFile(file, buf.Bytes(), 0o600))
				case "truncated-gzip":
					body, err := os.ReadFile(file)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(file, body[:len(body)-5], 0o600))
				}
				reader := seedStore(t, filepath.Join(t.TempDir(), "reader.db"))
				require.NoError(t, reader.SetSyncState(ctx, "api-bot", "history_coverage_v1", "same", "local"))
				before := admissionSnapshot(t, reader)
				importer := Import
				if restore {
					importer = Restore
				}
				_, err := importer(ctx, reader, opts)
				require.Error(t, err)
				if failure == "count" {
					require.ErrorContains(t, err, "row count mismatch")
				}
				require.Equal(t, before, admissionSnapshot(t, reader))
				writeHistorySnapshot(t, opts.RepoPath, &manifest, []map[string]any{
					historySnapshotRow("api-bot", "history_coverage_v1", "same", "{opaque invalid json"),
				}, false)
				_, err = importer(ctx, reader, opts)
				require.NoError(t, err)
				var text string
				require.NoError(t, reader.DB().QueryRow(`select text from messages`).Scan(&text))
				require.Equal(t, "incoming replacement", text)
				var checkpoints int
				require.NoError(t, reader.DB().QueryRow(`select count(*) from sync_state where entity_type='history_coverage_v1' and source_name='api-bot'`).Scan(&checkpoints))
				require.Equal(t, map[bool]int{false: 1, true: 0}[restore], checkpoints)
			})
		}
	}
}

func TestSharedHistoricalCoverageClampsLocalPending(t *testing.T) {
	for _, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restore=%t", restore), func(t *testing.T) {
			ctx := context.Background()
			source := seedStore(t, filepath.Join(t.TempDir(), "source.db"))
			require.NoError(t, source.SetSyncState(ctx, "doctor", "threads", "coverage", "full"))
			opts := Options{RepoPath: filepath.Join(t.TempDir(), "share")}
			manifest, err := Export(ctx, source, opts)
			require.NoError(t, err)
			require.Equal(t, 1, manifest.Version)
			reader := seedStore(t, filepath.Join(t.TempDir(), "reader.db"))
			scope := store.APIHistoryScope{SourceName: "api-bot", WorkspaceID: "T1", ChannelID: "C1"}
			_, err = reader.BeginAPIHistory(ctx, scope, store.APIHistoryOptions{}, "1710000100.000000")
			require.NoError(t, err)
			pending, err := reader.APIHistory(ctx, scope)
			require.NoError(t, err)
			importer := Import
			if restore {
				importer = Restore
			}
			_, err = importer(ctx, reader, opts)
			require.NoError(t, err)
			raw, err := reader.GetSyncState(ctx, "doctor", "threads", "coverage")
			require.NoError(t, err)
			require.Equal(t, "full", raw, "shared markers remain historical data")
			state, err := reader.APIHistory(ctx, scope)
			require.NoError(t, err)
			if restore {
				require.Equal(t, store.APIHistoryState{}, state, "Restore still clears local progress rather than importing completion")
			} else {
				require.Equal(t, pending, state, "merge preserves the receiver's local pending attempt")
			}
			status, err := reader.Status(ctx)
			require.NoError(t, err)
			require.Equal(t, map[bool]string{true: "full", false: "partial"}[restore], status.ThreadState)
			require.Equal(t, 1, status.Messages)
		})
	}
}

func historySnapshotRow(source, entityType, key, value string) map[string]any {
	return map[string]any{"source_name": source, "entity_type": entityType, "entity_id": key, "value": value, "updated_at": "2000-01-01T00:00:00Z"}
}

func writeHistorySnapshot(t *testing.T, repoPath string, manifest *Manifest, rows []map[string]any, legacy bool) string {
	t.Helper()
	table := snapshotTable(t, *manifest, "sync_state")
	file := tableManifestFiles(*table)[0]
	table.Rows, table.File, table.Files = len(rows), "", []string{file}
	if legacy {
		table.File, table.Files = file, nil
	}
	groups := [][]map[string]any{rows}
	if !legacy && len(rows) > 1 {
		table.Files = append(table.Files, "tables/sync_state/000002.jsonl.gz")
		groups = [][]map[string]any{rows[:1], rows[1:]}
	}
	for j, group := range groups {
		writeSnapshotShard(t, repoPath, tableManifestFiles(*table)[j], group)
	}
	writeManifest(t, repoPath, *manifest)
	return filepath.Join(repoPath, filepath.FromSlash(file))
}

func snapshotTable(t *testing.T, manifest Manifest, name string) *TableManifest {
	t.Helper()
	for i := range manifest.Tables {
		if manifest.Tables[i].Name == name {
			return &manifest.Tables[i]
		}
	}
	t.Fatalf("snapshot missing table %q", name)
	return nil
}

func writeSnapshotShard(t *testing.T, repoPath, file string, rows []map[string]any) {
	t.Helper()
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	enc := json.NewEncoder(gz)
	for _, row := range rows {
		require.NoError(t, enc.Encode(row))
	}
	require.NoError(t, gz.Close())
	require.NoError(t, os.WriteFile(filepath.Join(repoPath, filepath.FromSlash(file)), compressed.Bytes(), 0o600))
}

func historySnapshotRows(t *testing.T, repoPath string, table TableManifest) []map[string]any {
	t.Helper()
	var result []map[string]any
	for _, rel := range tableManifestFiles(table) {
		body, err := os.ReadFile(filepath.Join(repoPath, filepath.FromSlash(rel)))
		require.NoError(t, err)
		gz, err := gzip.NewReader(bytes.NewReader(body))
		require.NoError(t, err)
		dec := json.NewDecoder(gz)
		dec.UseNumber()
		for {
			var row map[string]any
			err := dec.Decode(&row)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			result = append(result, row)
		}
		require.NoError(t, gz.Close())
	}
	return result
}

func writeManifest(t *testing.T, repoPath string, manifest Manifest) {
	t.Helper()
	body, err := json.MarshalIndent(manifest, "", "  ")
	require.NoError(t, err)
	body = append(body, '\n')
	require.NoError(t, os.WriteFile(filepath.Join(repoPath, ManifestName), body, 0o600))
}

func dropSnapshotColumns(t *testing.T, repoPath string, table *TableManifest, columns ...string) {
	t.Helper()
	table.Columns = slices.DeleteFunc(table.Columns, func(c string) bool { return slices.Contains(columns, c) })
	for _, file := range tableManifestFiles(*table) {
		rows := historySnapshotRows(t, repoPath, TableManifest{File: file})
		for _, row := range rows {
			for _, c := range columns {
				delete(row, c)
			}
		}
		writeSnapshotShard(t, repoPath, file, rows)
	}
}

func assertArchiveStillPresent(t *testing.T, ctx context.Context, s *store.Store) {
	t.Helper()
	rows, err := s.Search(ctx, "", "archive", 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "git backed archive works", rows[0].Text)
}

func testGitCommit(t *testing.T, ctx context.Context, repoPath string, message string) {
	t.Helper()
	require.NoError(t, testGitRun(ctx, repoPath, "add", "."))
	require.NoError(t, testGitRun(ctx, repoPath,
		"-c", "commit.gpgsign=false",
		"-c", "user.name=slacrawl-test",
		"-c", "user.email=slacrawl-test@example.invalid",
		"commit", "-m", message,
	))
}

func testGitRun(ctx context.Context, dir string, args ...string) error {
	_, err := testGitOutput(ctx, dir, args...)
	return err
}

func testGitOutput(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	body, err := cmd.CombinedOutput()
	if err != nil {
		return string(body), fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(body)))
	}
	return string(body), nil
}

func seedStore(t *testing.T, path string) *store.Store {
	t.Helper()
	s, err := store.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })

	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	require.NoError(t, s.UpsertWorkspace(ctx, store.Workspace{
		ID:        "T1",
		Name:      "team",
		RawJSON:   "{}",
		UpdatedAt: now,
	}))
	require.NoError(t, s.UpsertChannel(ctx, store.Channel{
		ID:          "C1",
		WorkspaceID: "T1",
		Name:        "general",
		Kind:        "public_channel",
		RawJSON:     "{}",
		UpdatedAt:   now,
	}))
	require.NoError(t, s.UpsertUser(ctx, store.User{
		ID:          "U1",
		WorkspaceID: "T1",
		Name:        "alice",
		RawJSON:     "{}",
		UpdatedAt:   now,
	}))
	require.NoError(t, s.UpsertMessage(ctx, store.Message{
		ChannelID:      "C1",
		TS:             "123.456",
		WorkspaceID:    "T1",
		UserID:         "U1",
		Text:           "git backed archive works",
		NormalizedText: "git backed archive works",
		SourceRank:     2,
		SourceName:     "api-bot",
		RawJSON:        "{}",
		UpdatedAt:      now,
	}, []store.Mention{{Type: "user", TargetID: "U1", DisplayText: "alice"}}))
	require.NoError(t, s.SetSyncState(ctx, "api-bot", "workspace", "T1", now.Format(time.RFC3339Nano)))
	return s
}

func TestDesktopReadMarkerSnapshotCompatibility(t *testing.T) {
	for _, mode := range []string{"empty-merge", "local-conflict-merge", "restore"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			source := seedStore(t, filepath.Join(dir, "source.db"))
			for _, marker := range [][3]string{
				{"read_marker", "C1", "legacy-channel"},
				{"read_marker", "[\"T1\",\"C1\"]", "legacy-json-looking-channel"},
				{"read_marker_v1", "[\"T1\",\"C1\"]", "123"},
				{"read_marker_v1", "[\"T2\",\"C1\"]", "456"},
			} {
				require.NoError(t, source.SetSyncState(ctx, "desktop", marker[0], marker[1], marker[2]))
			}
			markers := func(st *store.Store) []map[string]any {
				rows, err := st.QueryReadOnly(ctx, "select * from sync_state where source_name='desktop' and entity_type in ('read_marker','read_marker_v1') order by entity_type,entity_id")
				require.NoError(t, err)
				return rows
			}
			expected := markers(source)
			opts := Options{RepoPath: filepath.Join(dir, "share")}
			_, err := Export(ctx, source, opts)
			require.NoError(t, err)
			require.Equal(t, expected, markers(source))
			reader, err := store.Open(filepath.Join(dir, "reader.db"))
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()
			if mode != "empty-merge" {
				require.NoError(t, reader.SetSyncState(ctx, "desktop", "read_marker", "C1", "local-legacy"))
				require.NoError(t, reader.SetSyncState(ctx, "desktop", "read_marker_v1", "[\"T1\",\"C1\"]", "999"))
			}
			if mode == "restore" {
				require.NoError(t, reader.SetSyncState(ctx, "desktop", "read_marker_v1", "[\"T9\",\"C9\"]", "extra"))
				_, err = Restore(ctx, reader, opts)
			} else {
				if mode == "local-conflict-merge" {
					// Generic snapshot merge keeps local conflicts in both
					// namespaces; it neither attributes nor rewrites legacy keys.
					for _, local := range markers(reader) {
						for i, incoming := range expected {
							if local["entity_type"] == incoming["entity_type"] && local["entity_id"] == incoming["entity_id"] {
								expected[i] = local
							}
						}
					}
				}
				_, err = Import(ctx, reader, opts)
			}
			require.NoError(t, err)
			require.Equal(t, expected, markers(reader))
		})
	}
}

func TestEventCleanupShareMergeAndRestore(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := source.DB().Exec(`insert into message_events(channel_id,ts,source_name,event_type,payload_json,created_at)
select channel_id,ts,source_name,event_type,payload_json,created_at from message_events`)
	require.NoError(t, err)
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	reader, err := store.Open(filepath.Join(dir, "reader.db"))
	require.NoError(t, err)
	defer reader.Close()
	count := func(want int) {
		t.Helper()
		var n int
		require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&n))
		require.Equal(t, want, n)
	}
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	count(2)
	n, err := source.DedupeMessageEvents(ctx, "", true)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	count(2)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	count(1)
	require.NoError(t, reader.UpsertMessage(ctx, store.Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"last_read":"4"}`, UpdatedAt: time.Now()}, nil))
	count(1)
}

func TestEventReversionAfterMergingNoncanonicalSource(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"B"}`, UpdatedAt: time.Now()}
	var observed string
	require.NoError(t, reader.DB().QueryRow("select updated_at from messages").Scan(&observed))
	var err error
	msg.UpdatedAt, err = time.Parse(time.RFC3339Nano, observed)
	require.NoError(t, err)
	require.NoError(t, source.UpsertMessage(ctx, msg, nil))
	owner := msg
	owner.SourceName, owner.SourceRank = "api-user", 1
	require.NoError(t, reader.UpsertMessage(ctx, owner, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	var last string
	require.NoError(t, reader.DB().QueryRow("select payload_json from message_events where source_name='api-bot' order by id desc limit 1").Scan(&last))
	require.Equal(t, msg.RawJSON, last)
	msg.RawJSON = `{"last_read":"1"}`
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	require.NoError(t, reader.DB().QueryRow("select payload_json from message_events where source_name='api-bot' order by id desc limit 1").Scan(&last))
	require.Equal(t, msg.RawJSON, last)
}

func TestOlderShareEventsDoNotHideReversion(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2,
		RawJSON: `{"reactions":[{"name":"sparkles","count":1}]}`, UpdatedAt: time.Now().UTC().Truncate(time.Second).Add(time.Second + time.Nanosecond)}
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	msg.RawJSON = `{}`
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	for range 2 {
		require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	}
	n, err := reader.DedupeMessageEvents(ctx, "", true)
	require.NoError(t, err)
	require.Zero(t, n)
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&count))
	require.Equal(t, 4, count)
}

func TestCompactingOlderShareEventsKeepsLocalReplayHead(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	source := seedStore(t, filepath.Join(dir, "source.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2,
		RawJSON: `{"text":"local"}`, UpdatedAt: time.Now().UTC().Add(time.Hour)}
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	_, err = reader.PurgeMessages(ctx, store.PurgeOptions{Before: time.Unix(1, 0), KeepMessageEvents: 1, Delete: true})
	require.NoError(t, err)
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	msg.RawJSON = `{}`
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&count))
	require.Equal(t, 2, count)
}

func TestCleanedArchiveMergingIntermediateObservation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	source := seedStore(t, filepath.Join(dir, "source.db"))
	base := time.Now().UTC()
	msg := store.Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{}`, UpdatedAt: base.Add(10 * time.Minute)}
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	// Simulate an archive recorded before per-source observations existed.
	_, err := reader.DB().Exec("drop trigger invalidate_older_message_observation; drop table message_event_observations")
	require.NoError(t, err)
	_, err = reader.DB().Exec(`insert into message_events(channel_id,ts,source_name,event_type,payload_json,created_at)
select channel_id,ts,source_name,event_type,payload_json,? from message_events`, msg.UpdatedAt.Format(time.RFC3339Nano))
	require.NoError(t, err)
	n, err := reader.DedupeMessageEvents(ctx, "", true)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	var triggers int
	require.NoError(t, reader.DB().QueryRow("select count(*) from sqlite_schema where name='invalidate_older_message_observation'").Scan(&triggers))
	require.Equal(t, 1, triggers)
	owner := msg
	owner.SourceName, owner.SourceRank = "api-user", 1
	require.NoError(t, reader.UpsertMessage(ctx, owner, nil))
	msg.UpdatedAt = base.Add(5 * time.Minute)
	msg.RawJSON = `{"text":"B"}`
	require.NoError(t, source.UpsertMessage(ctx, msg, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, source, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = base.Add(time.Hour)
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events where source_name='api-bot'").Scan(&count))
	require.Equal(t, 4, count)
}

func TestRestoredCanonicalMessageNewerThanLastEvent(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	base := time.Now().UTC()
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: `{}`, UpdatedAt: base.Add(time.Hour)}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	_, err := publisher.DB().Exec(`insert into message_events(channel_id,ts,event_type,source_name,payload_json,created_at)
values('C1','123.456','message','api-bot','{"text":"B"}',?)`, base.Add(time.Minute).Format(time.RFC3339Nano))
	require.NoError(t, err)
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = base.Add(2 * time.Hour)
	msg.RawJSON = `{"text":"B"}`
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&count))
	require.Equal(t, 3, count)
}

func TestRestoreAfterClockCorrection(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"B"}`, UpdatedAt: time.Now().UTC().Add(-time.Hour)}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = time.Now().UTC()
	msg.RawJSON = `{}`
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&count))
	require.Equal(t, 3, count)
}

func TestRestoreAfterClockCorrectionAndOwnerChange(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"B"}`, UpdatedAt: time.Now().UTC().Add(-time.Hour)}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	owner := msg
	owner.SourceName, owner.SourceRank = "api-user", 1
	require.NoError(t, publisher.UpsertMessage(ctx, owner, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = time.Now().UTC()
	msg.RawJSON = `{}`
	for range 2 {
		require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	}
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events where source_name='api-bot'").Scan(&count))
	require.Equal(t, 3, count)
}

func TestRestoreWithConflictingLegacyEventHistory(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"B"}`, EditedTS: "124", UpdatedAt: time.Now().UTC()}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	_, err := publisher.DB().Exec(`update messages set raw_json='{}',edited_ts='',updated_at=?`, msg.UpdatedAt.Add(time.Hour).Format(time.RFC3339Nano))
	require.NoError(t, err)
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err = Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = msg.UpdatedAt.Add(2 * time.Hour)
	msg.RawJSON, msg.EditedTS = `{}`, ""
	for range 2 {
		require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	}
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events").Scan(&count))
	require.Equal(t, 3, count)
}

func TestImportBetweenMatchingObservations(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	now := time.Now().UTC()
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"B"}`, UpdatedAt: now.Add(time.Minute)}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	msg.RawJSON = `{}`
	msg.UpdatedAt = now.Add(time.Hour)
	require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	owner := msg
	owner.SourceName, owner.SourceRank = "api-user", 1
	require.NoError(t, reader.UpsertMessage(ctx, owner, nil))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	_, err := Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	msg.UpdatedAt = now.Add(2 * time.Hour)
	for range 2 {
		require.NoError(t, reader.UpsertMessage(ctx, msg, nil))
	}
	var count int
	require.NoError(t, reader.DB().QueryRow("select count(*) from message_events where source_name='api-bot'").Scan(&count))
	require.Equal(t, 4, count)
}

func TestReplayClocksPreserveShareOrdering(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	local := seedStore(t, filepath.Join(dir, "local.db"))
	remote := seedStore(t, filepath.Join(dir, "remote.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	write := func(s *store.Store, label string, at time.Time) {
		t.Helper()
		require.NoError(t, s.UpsertWorkspace(ctx, store.Workspace{ID: "T1", Name: label, RawJSON: "{}", UpdatedAt: at}))
		require.NoError(t, s.UpsertChannel(ctx, store.Channel{ID: "C1", WorkspaceID: "T1", Name: label, Kind: "public_channel", RawJSON: "{}", UpdatedAt: at}))
		require.NoError(t, s.UpsertUser(ctx, store.User{ID: "U1", WorkspaceID: "T1", Name: label, RawJSON: "{}", UpdatedAt: at}))
		require.NoError(t, s.UpsertMessage(ctx, store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, Text: label, RawJSON: store.MarshalRaw(map[string]string{"text": label}), UpdatedAt: at, Files: []store.MessageFile{{FileID: "F1", Name: label, RawJSON: "{}"}}}, []store.Mention{{Type: "user", TargetID: "U1", DisplayText: label}}))
	}
	check := func(s *store.Store, label string) {
		t.Helper()
		for table, column := range map[string]string{"workspaces": "name", "channels": "name", "users": "name", "messages": "text", "message_files": "name", "message_mentions": "display_text"} {
			var actual string
			require.NoError(t, s.DB().QueryRow("select "+column+" from "+table).Scan(&actual))
			require.Equal(t, label, actual, table)
		}
	}
	write(local, "local", base)
	write(remote, "older", base.Add(time.Minute))
	write(local, "local", base.Add(2*time.Minute))
	// An older identical replay must not let the intervening share win.
	write(local, "local", base.Add(-time.Minute))
	_, err := local.DB().Exec(`create trigger reject_identical_head after update on message_event_heads
 when old.payload_json=new.payload_json begin select raise(abort,'repeated event head'); end`)
	require.NoError(t, err)
	_, err = Export(ctx, remote, opts)
	require.NoError(t, err)
	_, err = Import(ctx, local, opts)
	require.NoError(t, err)
	check(local, "local")
	_, err = Export(ctx, local, opts)
	require.NoError(t, err)
	_, err = Import(ctx, remote, opts)
	require.NoError(t, err)
	check(remote, "local")
	write(remote, "newer", base.Add(3*time.Minute))
	_, err = Export(ctx, remote, opts)
	require.NoError(t, err)
	_, err = Import(ctx, local, opts)
	require.NoError(t, err)
	check(local, "newer")
	var n int
	require.NoError(t, local.DB().QueryRow("select count(*) from row_observations").Scan(&n))
	require.Zero(t, n)
}

func TestRepeatedAbsenceBeatsStaleShareChildren(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	observe := func(s *store.Store, at int, present bool) {
		t.Helper()
		msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: "{}", UpdatedAt: base.Add(time.Duration(at) * time.Minute), Files: []store.MessageFile{}}
		var mentions []store.Mention
		if present {
			msg.Files = []store.MessageFile{{FileID: "F1", Name: "file", RawJSON: "{}"}}
			mentions = []store.Mention{{Type: "user", TargetID: "U1"}}
		}
		require.NoError(t, s.UpsertMessage(ctx, msg, mentions))
	}
	observe(publisher, 0, true)
	observe(publisher, 1, false)
	observe(reader, 2, true)
	observe(publisher, 3, false)
	observe(publisher, 0, false)
	_, err := Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	for _, table := range []string{"message_mentions", "message_files"} {
		var removed int
		require.NoError(t, reader.DB().QueryRow("select count(*) from "+table+" where deleted_at is not null").Scan(&removed))
		require.Equal(t, 1, removed, table)
	}
}

func TestImportedParentDeletionProtectsExistingChildTombstones(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	destination := seedStore(t, filepath.Join(dir, "reader.db"))
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	msg := store.Message{WorkspaceID: "T1", ChannelID: "C1", TS: "123.456", SourceName: "api-bot", SourceRank: 2, RawJSON: "{}", UpdatedAt: base, Files: []store.MessageFile{{FileID: "F1", Name: "file", RawJSON: "{}"}}}
	require.NoError(t, destination.UpsertMessage(ctx, msg, nil))
	msg.Files = []store.MessageFile{}
	msg.UpdatedAt = base.Add(time.Minute)
	require.NoError(t, destination.UpsertMessage(ctx, msg, nil))
	publish := func() {
		t.Helper()
		_, err := Export(ctx, publisher, opts)
		require.NoError(t, err)
		_, err = Import(ctx, destination, opts)
		require.NoError(t, err)
	}
	msg.DeletedTS = msg.TS
	msg.UpdatedAt = base.Add(3 * time.Minute)
	require.NoError(t, publisher.MarkMessageDeleted(ctx, msg, nil))
	publish()
	msg.DeletedTS = ""
	msg.UpdatedAt = base.Add(4 * time.Minute)
	msg.Files = []store.MessageFile{{FileID: "F1", Name: "file", RawJSON: "{}", UpdatedAt: base.Add(2 * time.Minute)}}
	require.NoError(t, publisher.UpsertMessage(ctx, msg, nil))
	publish()
	var deleted bool
	require.NoError(t, destination.DB().QueryRow("select deleted_at is not null from message_files where file_id='F1'").Scan(&deleted))
	require.True(t, deleted)
}

func TestRestoreCarriesParentDeletionToOlderChildTombstones(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	reader := seedStore(t, filepath.Join(dir, "reader.db"))
	publisher := seedStore(t, filepath.Join(dir, "publisher.db"))
	opts := Options{RepoPath: filepath.Join(dir, "share"), Branch: "main"}
	// A legacy snapshot can carry a complete child tombstone older than
	// the parent deletion, with no additional replay clock.
	_, err := publisher.DB().Exec(`
 update message_mentions set deleted_at='2030-01-01T00:01:00Z',updated_at='2030-01-01T00:01:00Z',deletion_source='api-bot',deletion_reason='absent_from_authoritative_message_payload';
 update messages set deleted_ts='123.456',updated_at='2030-01-01T00:03:00Z';`)
	require.NoError(t, err)
	_, err = Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Restore(ctx, reader, opts)
	require.NoError(t, err)
	_, err = publisher.DB().Exec(`
 update messages set deleted_ts='',updated_at='2030-01-01T00:04:00Z';
 update message_mentions set deleted_at=null,deletion_reason=null,deletion_source=null,updated_at='2030-01-01T00:02:00Z';`)
	require.NoError(t, err)
	_, err = Export(ctx, publisher, opts)
	require.NoError(t, err)
	_, err = Import(ctx, reader, opts)
	require.NoError(t, err)
	var absent bool
	require.NoError(t, reader.DB().QueryRow("select deleted_at is not null from message_mentions where target_id='U1'").Scan(&absent))
	require.True(t, absent)
}
