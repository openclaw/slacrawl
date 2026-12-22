package cli

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/stretchr/testify/require"
)

func TestDestructiveArgumentSafety(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      []string
		wantError string
	}{
		{"purge", []string{"--config", "", "purge", "--before", "2026-01-01", "--force"}, "--config"},
		{"restore", []string{"update", "--repo", "share", "--restore", "--ref", ""}, "--ref"},
		{"restore-help", []string{"update", "--repo", "share", "--restore", "--branch", "--help"}, ""},
		{"publish-help", []string{"publish", "--repo", "share", "--no-commit", "--message", "--help"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			t.Setenv("HOME", dir)
			t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
			isolateShareGit(t, t.TempDir())
			path, err := config.DefaultConfigPath()
			require.NoError(t, err)
			cfg := shareAdmissionConfig(dir)
			require.NoError(t, cfg.Save(path))
			seedArchiveStore(t, cfg.DBPath, "published")
			app := &App{Stdout: io.Discard, Stderr: io.Discard}
			require.NoError(t, app.Run(t.Context(), []string{"publish", "--repo", "share", "--no-commit"}))
			appendArchiveMessage(t, cfg.DBPath, "local only")
			before := sharePublishTree(t, dir)
			var out bytes.Buffer
			app.Stdout = &out
			starts, err := runTracingGit(t, t.Context(), app, tc.args)
			require.Equal(t, before, sharePublishTree(t, dir))
			require.Equal(t, int64(2), purgeTestMessageCount(t, cfg.DBPath))
			require.Zero(t, starts)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Empty(t, out.String())
			} else {
				require.NoError(t, err)
				require.Contains(t, out.String(), "Usage")
			}
		})
	}
}

func TestArgumentRegistry(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
	var stdout, stderr bytes.Buffer
	run := func(args []string) (*command, error) {
		stdout.Reset()
		stderr.Reset()
		c := &command{App: &App{Stdout: &stdout, Stderr: &stderr}}
		err := c.dispatch(t.Context(), args)
		require.Empty(t, c.configPath, "%q resolved config", args)
		require.Empty(t, stderr.String(), "%q", args)
		return c, err
	}
	paths := []string{""}
	for name := range commands {
		paths = append(paths, name)
	}
	for name := range groupHelp {
		paths = append(paths, name)
	}
	var values, switches, cases int
	for _, name := range paths {
		path := strings.Fields(name)
		c, err := run(append(path, "--help"))
		require.NoError(t, err, name)
		usage := stdout.String()
		require.Contains(t, usage, "Usage")
		require.Contains(t, usage, name)
		help := func(args []string) {
			_, err := run(args)
			require.NoError(t, err, "%q", args)
			require.Equal(t, usage, stdout.String(), "%q", args)
			cases++
		}
		help(append([]string{"help"}, path...))
		help(append([]string{"--help"}, path...))
		help(append(path, "extra", "-h"))
		if len(path) == 2 {
			help([]string{path[0], "--db", "--help", path[1]})
			help([]string{path[0], "--filename=", path[1], "-h"})
		}
		var opts options
		switch {
		case name == "":
			_, opts, err = c.rootParser()
			require.NoError(t, err)
		case c.fs != nil:
			opts = flagOptions(c.fs)
		}
		for option, boolean := range opts {
			flag := "--" + option
			help(append(path, flag, "--help"))
			help(append(path, flag, "-h"))
			help(append(path, flag+"=", "--help"))
			help(append(path, flag, "", "-h"))
			bad := [][]string{{flag + "="}, {flag + "= \t"}}
			if boolean {
				switches++
			} else {
				values++
				bad = append(bad, []string{flag}, []string{flag, ""}, []string{flag, " \t"},
					[]string{flag, "--other"}, []string{flag, "", flag, "valid"}, []string{flag, "valid", flag + "="})
			}
			for _, suffix := range bad {
				args := append(path, suffix...)
				_, err := run(args)
				require.ErrorContains(t, err, flag+" needs a value", "%q", args)
				require.Empty(t, stdout.String())
				cases++
			}
		}
	}
	t.Logf("%d paths including root, %d value options, %d switches, %d generated checks", len(paths), values, switches, cases)
}

func TestArgumentPositionalsAndLiterals(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Chdir(t.TempDir())
	t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
	var out bytes.Buffer
	app := &App{Stdout: &out, Stderr: &out}
	for _, name := range []string{"import", "search", "users", "channels", "sql", "subscribe", "completion"} {
		for _, args := range [][]string{{name, ""}, {name, "--", " \t"}, {name, "query", ""}} {
			require.ErrorContains(t, app.Run(t.Context(), args), "nonblank positional", "%q", args)
			require.Empty(t, out.String())
		}
	}
	for _, args := range [][]string{{"import"}, {"search"}, {"completion"}} {
		require.Error(t, app.Run(t.Context(), args))
		require.Empty(t, out.String())
	}
	for _, args := range [][]string{
		{"import", "--workspace", "T1", "--", "--help"},
		{"search", "--", "-h"},
		{"messages", "--channel=--help"},
		{"publish", "--message=-h"},
		{"--config=--help", "messages"},
	} {
		require.ErrorIs(t, app.Run(t.Context(), args), os.ErrNotExist, "%q", args)
		require.Empty(t, out.String())
	}
	require.NoError(t, (&App{}).Run(t.Context(), []string{"sync", "--help"}))
	require.NoError(t, app.Run(t.Context(), []string{"files", "--filename", "fetch", "--help"}))
	require.Contains(t, out.String(), "slacrawl files [flags]")
	for _, args := range [][]string{
		{"delivery", "--db", "--help", "cycle"},
		{"--config", "--help", "delivery", "cycle"},
		{"--config=", "delivery", "-h", "cycle"},
		{"--format", "invalid", "delivery", "cycle", "--db", "-h"},
	} {
		out.Reset()
		require.NoError(t, app.Run(t.Context(), args))
		require.Contains(t, out.String(), "Usage of delivery cycle:")
	}
}

func TestSQLArgumentCommentBoundary(t *testing.T) {
	path := directoryTestConfig(t)
	for _, query := range [][]string{
		{"--", "SELECT 1 AS n"},
		{"SELECT 1 AS n", "--", "WHERE 0"},
		{"SELECT 1 AS n", "--", "--help"},
	} {
		args := append([]string{"--config", path, "--json", "sql"}, query...)
		rows := runJSONRows(t, &App{}, args...)
		require.Equal(t, []map[string]any{{"n": float64(1)}}, rows)
	}
}

func TestSearchArgumentBooleanSpellings(t *testing.T) {
	path := directoryTestConfig(t)
	for _, value := range []string{"yes", "TrUE", "1", "NO", "false", "0"} {
		args := []string{"--config", path, "--json", "search", "--raw-fts=" + value, "--mode=invalid", "example"}
		app := &App{Stdout: io.Discard, Stderr: io.Discard}
		err := app.Run(t.Context(), args)
		switch value {
		case "yes", "TrUE", "1":
			require.NoError(t, err)
		default:
			require.ErrorContains(t, err, "invalid search mode")
		}
	}
}
