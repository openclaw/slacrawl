package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/report"
	"github.com/openclaw/slacrawl/internal/store"
)

func TestAnalyticsHelpCommand(t *testing.T) {
	for _, args := range [][]string{
		{"analytics", "--help"},
		{"analytics", "-h"},
		{"analytics", "help"},
	} {
		t.Run(args[1], func(t *testing.T) {
			stdout := &bytes.Buffer{}
			app := &App{Stdout: stdout, Stderr: stdout}

			require.NoError(t, app.Run(context.Background(), args))
			require.Contains(t, stdout.String(), "Usage: slacrawl analytics <subcommand> [flags]")
			require.Contains(t, stdout.String(), "digest")
			require.Contains(t, stdout.String(), "quiet")
			require.Contains(t, stdout.String(), "trends")
		})
	}
}

func TestAnalyticsCommands(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	configPath := filepath.Join(root, "config.toml")
	dbPath := filepath.Join(root, "archive.db")
	var stdout bytes.Buffer
	now := time.Date(2026, 4, 22, 12, 0, 0, 0, time.UTC)
	monday := time.Date(2026, 4, 20, 0, 0, 0, 0, time.UTC)
	app := &App{Stdout: &stdout, Stderr: &stdout, now: func() time.Time { return now }}
	require.NoError(t, app.Run(ctx, []string{"--config", configPath, "init", "--db", dbPath}))
	st, err := store.Open(dbPath)
	require.NoError(t, err)
	require.NoError(t, st.UpsertWorkspace(ctx, store.Workspace{ID: "T1", Name: "team", RawJSON: "{}", UpdatedAt: now}))
	require.NoError(t, st.UpsertUser(ctx, store.User{ID: "U1", WorkspaceID: "T1", Name: "alice", RawJSON: "{}", UpdatedAt: now}))
	for _, channel := range []struct {
		id, name string
		weeks    [3]int
	}{
		{"C1", "alpha", [3]int{2, 1, 1}},
		{"C2", "beta", [3]int{0, 2, 2}},
		{"C3", "quiet", [3]int{}},
		{"C4", "stale", [3]int{}},
	} {
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: channel.id, WorkspaceID: "T1", Name: channel.name, Kind: "public_channel", RawJSON: "{}", UpdatedAt: now}))
		for week, count := range channel.weeks {
			for i := range count {
				at := monday.AddDate(0, 0, 7*(week-2)).Add(time.Duration(i+1) * time.Hour)
				addAnalyticsMessage(t, st, channel.id, at)
			}
		}
	}
	addAnalyticsMessage(t, st, "C4", now.AddDate(0, 0, -45))
	require.NoError(t, st.Close())

	run := func(t *testing.T, args ...string) string {
		t.Helper()
		stdout.Reset()
		require.NoError(t, app.Run(ctx, append([]string{"--config", configPath}, args...)))
		return stdout.String()
	}
	t.Run("digest aliases", func(t *testing.T) {
		want := run(t, "--json", "digest", "--since", "7d", "--workspace", "T1")
		require.Contains(t, want, `"window_label": "7d"`)
		require.Equal(t, want, run(t, "--json", "analytics", "digest", "--since", "7d", "--workspace", "T1"))
		require.Equal(t, want, run(t, "analytics", "digest", "--since", "7d", "--workspace", "T1", "--format", "json"))
	})
	t.Run("quiet", func(t *testing.T) {
		var quiet report.Quiet
		body := run(t, "analytics", "quiet", "--workspace", "T1", "--since", "30d", "--format", "json")
		require.NoError(t, json.Unmarshal([]byte(body), &quiet))
		require.Len(t, quiet.Channels, 2)
		require.Equal(t, "C3", quiet.Channels[0].ChannelID)
		require.Equal(t, "C4", quiet.Channels[1].ChannelID)
	})
	t.Run("trends", func(t *testing.T) {
		var trends report.Trends
		body := run(t, "analytics", "trends", "--workspace", "T1", "--weeks", "3", "--format", "json")
		require.NoError(t, json.Unmarshal([]byte(body), &trends))
		require.Len(t, trends.Rows, 2)
		for i, want := range [][]int{{2, 1, 1}, {0, 2, 2}} {
			row := trends.Rows[i]
			require.Equal(t, []string{"alpha", "beta"}[i], row.ChannelName)
			require.Len(t, row.Weekly, len(want))
			for week, count := range want {
				require.Equal(t, count, row.Weekly[week].Messages)
			}
		}
	})
	t.Run("selected quiet channel", func(t *testing.T) {
		var trends report.Trends
		body := run(t, "analytics", "trends", "--workspace", "T1", "--channel", "quiet", "--weeks", "2", "--format", "json")
		require.NoError(t, json.Unmarshal([]byte(body), &trends))
		require.Len(t, trends.Rows, 1)
		require.Equal(t, "quiet", trends.Rows[0].ChannelName)
		require.Len(t, trends.Rows[0].Weekly, 2)
		for _, week := range trends.Rows[0].Weekly {
			require.Zero(t, week.Messages)
		}
	})
}

func addAnalyticsMessage(t *testing.T, st *store.Store, channel string, at time.Time) {
	t.Helper()
	require.NoError(t, st.UpsertMessage(t.Context(), store.Message{
		ChannelID: channel, TS: fmt.Sprintf("%d.000001", at.Unix()), WorkspaceID: "T1", UserID: "U1",
		Text: "msg", NormalizedText: "msg", SourceRank: 2, SourceName: "api-bot", RawJSON: "{}", UpdatedAt: at,
	}, nil))
}

func TestAnalyticsRejectsInvalidArgumentsBeforeConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.toml")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"trends", "--weeks", "2000000000"}, "--weeks must be 520 or fewer"},
		{[]string{"trends", "--weeks", "-1"}, "--weeks must be zero or greater"},
		{[]string{"quiet", "--since", "-1d"}, "parse --since: negative duration"},
		{[]string{"quiet", "typo", "--workspace", "T1"}, `analytics quiet does not accept positional arguments: ["typo" "--workspace" "T1"]`},
		{[]string{"trends", "typo", "--weeks", "3"}, `analytics trends does not accept positional arguments: ["typo" "--weeks" "3"]`},
	} {
		var stdout bytes.Buffer
		app := &App{Stdout: &stdout, Stderr: &stdout}
		err := app.Run(t.Context(), append([]string{"--config", path, "analytics"}, tc.args...))
		require.EqualError(t, err, tc.want)
	}
}
