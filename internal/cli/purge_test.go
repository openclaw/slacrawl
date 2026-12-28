package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/media"
	"github.com/openclaw/slacrawl/internal/store"
)

func TestResolvePurgeCutoff(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	cutoff, err := resolvePurgeCutoff(now, "", "90d")
	require.NoError(t, err)
	require.Equal(t, now.Add(-90*24*time.Hour), cutoff)

	cutoff, err = resolvePurgeCutoff(now, "2026-01-15", "")
	require.NoError(t, err)
	require.Equal(t, time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC), cutoff)

	_, err = resolvePurgeCutoff(now, "", "0d")
	require.ErrorContains(t, err, "greater than zero")
	_, err = resolvePurgeCutoff(now, "not-a-date", "")
	require.ErrorContains(t, err, "RFC3339 or YYYY-MM-DD")
}

func TestPurgeCommandPreviewsThenDeletes(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-120 * 24 * time.Hour)
	newTime := now.Add(-10 * 24 * time.Hour)
	mediaPath := "files/aa/old.txt"
	target, err := media.LocalPath(cacheDir, mediaPath)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o755))
	require.NoError(t, os.WriteFile(target, []byte("old media"), 0o600))
	retainedMediaPath := "files/bb/new.txt"
	retainedTarget, err := media.LocalPath(cacheDir, retainedMediaPath)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(retainedTarget), 0o755))
	require.NoError(t, os.WriteFile(retainedTarget, []byte("new media"), 0o600))

	st, err := store.Open(dbPath)
	require.NoError(t, err)
	require.NoError(t, st.UpsertMessage(context.Background(), store.Message{
		WorkspaceID: "T1", ChannelID: "C1", TS: purgeTestSlackTS(oldTime),
		Text: "old", NormalizedText: "old", SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: oldTime,
		Files: []store.MessageFile{{
			FileID: "F1", Name: "old.txt", MediaPath: mediaPath, ContentSize: int64(len("old media")),
			FetchStatus: "fetched", RawJSON: "{}", UpdatedAt: oldTime,
		}},
	}, nil))
	require.NoError(t, st.UpsertMessage(context.Background(), store.Message{
		WorkspaceID: "T1", ChannelID: "C1", TS: purgeTestSlackTS(newTime),
		Text: "new", NormalizedText: "new", SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: newTime,
		Files: []store.MessageFile{{
			FileID: "F2", Name: "new.txt", MediaPath: retainedMediaPath, ContentSize: int64(len("new media")),
			FetchStatus: "fetched", RawJSON: "{}", UpdatedAt: newTime,
		}},
	}, nil))
	require.NoError(t, st.Close())

	flags := []string{"--older-than", "90d", "--workspace", "T1"}
	preview := runPurgeJSON(t, configPath, now, flags...)
	require.True(t, preview.DryRun)
	require.Equal(t, int64(1), preview.Messages)
	require.Equal(t, int64(1), preview.CachedMediaFiles)
	require.Equal(t, int64(1), preview.CachedMediaRetained)
	require.FileExists(t, target)
	require.FileExists(t, retainedTarget)
	require.Equal(t, int64(2), purgeTestMessageCount(t, dbPath))

	executed := runPurgeJSON(t, configPath, now, append(flags, "--force", "--vacuum")...)
	require.False(t, executed.DryRun)
	require.True(t, executed.Vacuumed)
	require.Equal(t, int64(1), executed.CachedMediaDeleted)
	require.Equal(t, int64(1), executed.CachedMediaRetained)
	require.NoFileExists(t, target)
	require.FileExists(t, retainedTarget)
	require.Equal(t, int64(1), purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandValidatesSafetyFlags(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	app := &App{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}, now: func() time.Time { return now }}

	err := app.Run(context.Background(), []string{"purge"})
	require.ErrorContains(t, err, "exactly one")
	err = app.Run(context.Background(), []string{"purge", "--before", "2026-01-01", "--older-than", "90d"})
	require.ErrorContains(t, err, "exactly one")
	err = app.Run(context.Background(), []string{"purge", "--before", "2026-01-01", "--vacuum"})
	require.ErrorContains(t, err, "--vacuum requires --force")
	err = app.Run(context.Background(), []string{"purge", "--before", "2026-06-11"})
	require.ErrorContains(t, err, "future")
	err = app.Run(context.Background(), []string{"purge", "--before", "2026-01-01", "--workspace", " "})
	require.ErrorContains(t, err, "--workspace needs a value")
	err = app.Run(context.Background(), []string{"purge", "--before", "2026-01-01", "--keep-message-events", "0"})
	require.ErrorContains(t, err, "--keep-message-events must be greater than zero")
}

func TestPurgeCommandPreviewsAndCompactsRetainedMessageEvents(t *testing.T) {
	configPath, dbPath := purgeFixture(t, "")

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	messageTime := now.Add(-24 * time.Hour)
	st, err := store.Open(dbPath)
	require.NoError(t, err)
	require.NoError(t, st.UpsertMessage(context.Background(), store.Message{
		WorkspaceID: "T1", ChannelID: "C1", TS: purgeTestSlackTS(messageTime),
		Text: "retained", NormalizedText: "retained", SourceRank: 3,
		SourceName: "desktop-indexeddb", RawJSON: `{"version":0}`, UpdatedAt: messageTime,
	}, nil))
	for i := 1; i <= 4; i++ {
		_, err := st.DB().ExecContext(context.Background(), `
insert into message_events (channel_id, ts, event_type, source_name, payload_json, created_at)
values ('C1', ?, 'message', 'desktop-indexeddb', ?, ?)
`, purgeTestSlackTS(messageTime), fmt.Sprintf(`{"version":%d}`, i), messageTime.Add(time.Duration(i)*time.Second).Format(time.RFC3339))
		require.NoError(t, err)
	}
	require.NoError(t, st.Close())

	flags := []string{"--before", "2026-01-01", "--keep-message-events", "2", "--keep-media"}
	preview := runPurgeJSON(t, configPath, now, flags...)
	require.True(t, preview.DryRun)
	require.Equal(t, 2, preview.KeepMessageEvents)
	require.Equal(t, int64(3), preview.CompactedMessageEvents)
	require.Equal(t, int64(5), purgeTestTableCount(t, dbPath, "message_events"))

	executed := runPurgeJSON(t, configPath, now, append(flags, "--force")...)
	require.False(t, executed.DryRun)
	require.Equal(t, int64(3), executed.CompactedMessageEvents)
	require.Equal(t, int64(2), purgeTestTableCount(t, dbPath, "message_events"))
	require.Equal(t, int64(1), purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandKeepMedia(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	mediaPath := "files/aa/kept.txt"
	target, err := media.LocalPath(cacheDir, mediaPath)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o755))
	require.NoError(t, os.WriteFile(target, []byte("keep"), 0o600))

	seedOldPurgeMessage(t, dbPath, now, store.MessageFile{
		FileID: "F1", Name: "kept.txt", MediaPath: mediaPath, ContentSize: 4,
		FetchStatus: "fetched", RawJSON: "{}",
	})

	response := runPurgeJSON(t, configPath, now, "--older-than", "90d", "--force", "--keep-media")
	require.True(t, response.KeepMedia)
	require.Zero(t, response.CachedMediaDeleted)
	require.FileExists(t, target)
	require.Zero(t, purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandRequiresCacheDirBeforeDeletingMedia(t *testing.T) {
	configPath, dbPath := purgeFixture(t, "")

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	seedOldPurgeMessage(t, dbPath, now, store.MessageFile{
		FileID: "F1", Name: "old.txt", MediaPath: "files/aa/old.txt",
		FetchStatus: "fetched", RawJSON: "{}",
	})

	app := &App{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}, now: func() time.Time { return now }}
	err := app.Run(context.Background(), []string{
		"--config", configPath, "purge", "--older-than", "90d", "--force",
	})
	require.ErrorContains(t, err, "cache dir is required")
	require.Equal(t, int64(1), purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandWithoutCacheDirDeletesDatabaseOnlyRows(t *testing.T) {
	configPath, dbPath := purgeFixture(t, "")

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	seedOldPurgeMessage(t, dbPath, now)

	app := &App{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}, now: func() time.Time { return now }}
	require.NoError(t, app.Run(context.Background(), []string{
		"--config", configPath, "purge", "--older-than", "90d", "--force",
	}))
	require.Zero(t, purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandRetriesOrphanedMediaCleanup(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)
	st, err := store.Open(dbPath)
	require.NoError(t, err)
	require.NoError(t, st.Close())

	target, err := media.LocalPath(cacheDir, "files/aa/orphan.txt")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(target), 0o755))
	require.NoError(t, os.WriteFile(target, []byte("orphan"), 0o600))

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	preview := runPurgeJSON(t, configPath, now, "--older-than", "90d")
	require.True(t, preview.DryRun)
	require.Equal(t, int64(1), preview.CachedMediaFiles)
	require.FileExists(t, target)

	response := runPurgeJSON(t, configPath, now, "--older-than", "90d", "--force")
	require.Zero(t, response.Messages)
	require.Equal(t, int64(1), response.CachedMediaDeleted)
	require.NoFileExists(t, target)
}

func TestPurgeCommandReportsMissingSelectedMedia(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	seedOldPurgeMessage(t, dbPath, now, store.MessageFile{
		FileID: "F1", Name: "missing.txt", MediaPath: "files/aa/missing.txt", ContentSize: 42,
		FetchStatus: "fetched", RawJSON: "{}",
	})

	response := runPurgeJSON(t, configPath, now, "--older-than", "90d", "--force")
	require.Equal(t, int64(1), response.CachedMediaFiles)
	require.Equal(t, int64(42), response.CachedMediaBytes)
	require.Zero(t, response.CachedMediaDeleted)
	require.Equal(t, int64(1), response.CachedMediaMissing)
	require.Zero(t, purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandReportsPostCommitCleanupFailure(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires additional privileges on Windows")
	}
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)
	require.NoError(t, os.MkdirAll(cacheDir, 0o755))
	brokenRoot := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(brokenRoot, []byte("not a media root"), 0o600))
	require.NoError(t, os.Symlink(brokenRoot, filepath.Join(cacheDir, "media")))

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	seedOldPurgeMessage(t, dbPath, now)

	var stdout bytes.Buffer
	app := &App{Stdout: &stdout, Stderr: &stdout, now: func() time.Time { return now }}
	err := app.Run(context.Background(), []string{
		"--config", configPath, "--json", "purge", "--older-than", "90d", "--force",
	})
	require.ErrorContains(t, err, "database purge committed")
	var response purgeResponse
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &response))
	require.False(t, response.DryRun)
	require.Equal(t, int64(1), response.Messages)
	require.Zero(t, purgeTestMessageCount(t, dbPath))
}

func TestPurgeCommandSucceedsWithSymlinkedMediaRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires additional privileges on Windows")
	}
	cacheDir := filepath.Join(t.TempDir(), "cache")
	configPath, dbPath := purgeFixture(t, cacheDir)
	require.NoError(t, os.MkdirAll(cacheDir, 0o755))
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(cacheDir, "media")))

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	seedOldPurgeMessage(t, dbPath, now)

	response := runPurgeJSON(t, configPath, now, "--older-than", "90d", "--force")
	require.Equal(t, int64(1), response.Messages)
	require.Zero(t, purgeTestMessageCount(t, dbPath))
}

func TestMergePurgeMediaCountsEachPathAtItsLargestSize(t *testing.T) {
	selected := []store.PurgeMedia{{Path: "b", Size: 4}, {Path: "a", Size: 2}}
	cached := []media.CachedFile{{Path: "a", Size: 3}, {Path: "b", Size: 1}, {Path: "c"}}
	require.Equal(t, []store.PurgeMedia{
		{Path: "a", Size: 3}, {Path: "b", Size: 4}, {Path: "c"},
	}, mergePurgeMedia(selected, cached))
}

func TestRemovePurgeMediaContinuesAfterFailure(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires additional privileges on Windows")
	}
	cacheDir := t.TempDir()
	root := filepath.Join(cacheDir, "media")
	outside := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "files", "aa"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "files", "bb"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "bad.txt"), []byte("bad"), 0o600))
	require.NoError(t, os.Symlink(filepath.Join(outside, "bad.txt"), filepath.Join(root, "files", "aa", "bad.txt")))
	goodPath := filepath.Join(root, "files", "bb", "good.txt")
	require.NoError(t, os.WriteFile(goodPath, []byte("good"), 0o600))

	deleted, missing, failures, errs := removePurgeMedia(cacheDir, []store.PurgeMedia{
		{Path: "files/aa/bad.txt"},
		{Path: "files/bb/good.txt"},
		{Path: "files/cc/missing.txt"},
	})
	require.Equal(t, int64(1), deleted)
	require.Equal(t, int64(1), missing)
	require.Equal(t, []string{"files/aa/bad.txt"}, failures)
	require.Len(t, errs, 1)
	require.NoFileExists(t, goodPath)
	require.FileExists(t, filepath.Join(outside, "bad.txt"))
}

func purgeFixture(t *testing.T, cacheDir string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.toml")
	cfg := config.Default()
	cfg.DBPath = filepath.Join(dir, "slacrawl.db")
	cfg.CacheDir = cacheDir
	require.NoError(t, cfg.Save(configPath))
	return configPath, cfg.DBPath
}

func seedOldPurgeMessage(t *testing.T, dbPath string, now time.Time, files ...store.MessageFile) {
	t.Helper()
	st, err := store.Open(dbPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	oldTime := now.Add(-120 * 24 * time.Hour)
	for i := range files {
		files[i].UpdatedAt = oldTime
	}
	require.NoError(t, st.UpsertMessage(t.Context(), store.Message{
		WorkspaceID: "T1", ChannelID: "C1", TS: purgeTestSlackTS(oldTime),
		Text: "old", NormalizedText: "old", SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: oldTime,
		Files: files,
	}, nil))
}

func runPurgeJSON(t *testing.T, configPath string, now time.Time, flags ...string) purgeResponse {
	t.Helper()
	var stdout bytes.Buffer
	app := &App{Stdout: &stdout, Stderr: &stdout, now: func() time.Time { return now }}
	args := []string{"--config", configPath, "--json", "purge"}
	require.NoError(t, app.Run(t.Context(), append(args, flags...)))
	var response purgeResponse
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &response))
	return response
}

func purgeTestMessageCount(t *testing.T, dbPath string) int64 {
	return purgeTestTableCount(t, dbPath, "messages")
}

func purgeTestTableCount(t *testing.T, dbPath, table string) int64 {
	t.Helper()
	st, err := store.Open(dbPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	rows, err := st.QueryReadOnly(context.Background(), "select count(*) as n from "+table)
	require.NoError(t, err)
	return rows[0]["n"].(int64)
}

func purgeTestSlackTS(value time.Time) string {
	return fmt.Sprintf("%d.%06d", value.UTC().Unix(), value.UTC().Nanosecond()/1000)
}

func TestPurgeDedupeMessageEvents(t *testing.T) {
	path, db := purgeFixture(t, "")
	now := time.Unix(1710000010, 0)
	seedOldPurgeMessage(t, db, now)
	st, err := store.Open(db)
	require.NoError(t, err)
	_, err = st.DB().Exec(`
delete from message_events;
insert into message_events(id,channel_id,ts,source_name,event_type,payload_json,created_at)
select v.id, m.channel_id, m.ts, v.source, v.kind, v.payload, 'same instant'
from messages m cross join (
    select 1 id, 'api-bot' source, 'message' kind, '{"text":"A"}' payload
    union all select 2,'desktop-indexeddb','message','{"text":"A"}'
    union all select 3,'api-bot','message','{"text":"A","last_read":"2"}'
    union all select 4,'api-bot','message','{"text":"B"}'
    union all select 5,'api-bot','message','{"text":"A"}'
    union all select 6,'api-bot','message_deleted','{"deleted_ts":"2"}'
    union all select 7,'api-bot','message','{"text":"A"}'
    union all select 8,'desktop-indexeddb','message','{"text":"A"}'
    union all select 9,'api-bot','message','{"text":"A"}'
) v`)
	require.NoError(t, err)
	before, err := st.QueryReadOnly(t.Context(), "select * from messages")
	require.NoError(t, err)
	require.NoError(t, st.Close())
	flags := []string{"--dedupe-message-events"}
	require.Zero(t, runPurgeJSON(t, path, now, append(flags, "--workspace", "T2")...).CompactedMessageEvents)
	preview := runPurgeJSON(t, path, now, flags...)
	require.True(t, preview.DryRun)
	require.EqualValues(t, 3, preview.CompactedMessageEvents)
	require.EqualValues(t, 9, purgeTestTableCount(t, db, "message_events"))
	executed := runPurgeJSON(t, path, now, append(flags, "--force", "--vacuum", "--workspace", "T1")...)
	require.False(t, executed.DryRun)
	require.True(t, executed.Vacuumed)
	require.EqualValues(t, 3, executed.CompactedMessageEvents)
	require.Zero(t, runPurgeJSON(t, path, now, flags...).CompactedMessageEvents)
	st, err = store.OpenReadOnly(db)
	require.NoError(t, err)
	defer st.Close()
	after, err := st.QueryReadOnly(t.Context(), "select * from messages")
	require.NoError(t, err)
	require.Equal(t, before, after)
	var ids string
	require.NoError(t, st.DB().QueryRow("select group_concat(id order by id) from message_events").Scan(&ids))
	require.Equal(t, "1,2,4,5,6,7", ids)
	for _, conflict := range [][]string{{"--before", "2026-01-01"}, {"--older-than", "1d"}, {"--keep-message-events", "1"}, {"--keep-media"}} {
		app := &App{Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{}}
		err := app.Run(t.Context(), append([]string{"--config", path, "purge", "--dedupe-message-events", "--force"}, conflict...))
		require.ErrorContains(t, err, "cannot combine")
	}
}
