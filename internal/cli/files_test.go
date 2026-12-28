package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
)

func fileListFixture(t testing.TB, count int) string {
	t.Helper()
	t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
	dir := t.TempDir()
	cfg := config.Default()
	cfg.DBPath = filepath.Join(dir, "archive.db")
	cfg.CacheDir = filepath.Join(dir, "cache")
	cfg.WorkspaceID = "T1"
	configPath := filepath.Join(dir, "config.toml")
	require.NoError(t, cfg.Save(configPath))
	require.NoError(t, os.MkdirAll(filepath.Join(cfg.CacheDir, "media"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(cfg.CacheDir, "media", "cached"), nil, 0o600))
	st, err := store.Open(cfg.DBPath)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	_, err = st.DB().ExecContext(t.Context(), `
with recursive files(n) as (select 1 union all select n+1 from files where n < ?)
insert into message_files(workspace_id,channel_id,ts,file_id,media_path,raw_json,updated_at)
select 'T1','C1',printf('%d.000000',1800000000-n),'F'||n,
       case n%4 when 1 then 'cached' when 2 then 'gone' when 3 then '' else '../invalid' end,
       '{}','2026-01-01T00:00:00Z' from files`, count)
	require.NoError(t, err)
	return configPath
}

func TestFilesMissingLimit(t *testing.T) {
	configPath := fileListFixture(t, 5)
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{[]string{"--limit", "1"}, []string{"F1"}},
		{[]string{"--missing", "--limit", "1"}, []string{"F2"}},
		{[]string{"--missing", "--limit", "0"}, []string{"F2", "F3", "F4"}},
		{[]string{"--missing", "--limit", "1", "--all"}, []string{"F2", "F3", "F4"}},
		{[]string{"--missing", "--file", "F1"}, []string{}},
	} {
		var stdout bytes.Buffer
		app := &App{Stdout: &stdout, Stderr: io.Discard}
		args := append([]string{"--config", configPath, "--json", "files"}, tc.args...)
		require.NoError(t, app.Run(t.Context(), args))
		var rows []store.FileRow
		require.NoError(t, json.Unmarshal(stdout.Bytes(), &rows))
		require.NotNil(t, rows)
		require.Len(t, rows, len(tc.want), tc.args)
		for i, id := range tc.want {
			require.Equal(t, id, rows[i].FileID, tc.args)
		}
	}
}

func BenchmarkFilesMissingLimit(b *testing.B) {
	configPath := fileListFixture(b, 10000)
	app := &App{Stdout: io.Discard, Stderr: io.Discard}
	args := []string{"--config", configPath, "--json", "files", "--missing", "--limit", "50"}
	b.ReportAllocs()
	for b.Loop() {
		if err := app.Run(b.Context(), args); err != nil {
			b.Fatal(err)
		}
	}
}
