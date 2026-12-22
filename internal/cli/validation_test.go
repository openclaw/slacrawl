package cli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/stretchr/testify/require"
)

func TestAnalyticsSubcommandHelpIgnoresConfig(t *testing.T) {
	for _, command := range []string{"digest", "quiet", "trends"} {
		for _, help := range []string{"--help", "-h"} {
			t.Run(command+help, func(t *testing.T) {
				for _, malformed := range []bool{false, true} {
					configPath := filepath.Join(t.TempDir(), "config.toml")
					if malformed {
						require.NoError(t, os.WriteFile(configPath, []byte("invalid = ["), 0o600))
					}
					var output bytes.Buffer
					app := &App{Stdout: &output, Stderr: &output}
					err := app.Run(context.Background(), []string{"--config", configPath, "analytics", command, help})
					require.NoError(t, err)
					require.Contains(t, output.String(), "Usage")
					flag := "since"
					if command == "trends" {
						flag = "weeks"
					}
					require.Contains(t, output.String(), flag, "help must describe the command flags")
				}
			})
		}
	}
}

func TestRejectIgnoredArgumentsBeforeSideEffects(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"init", "extra", "--workspace", "T1"}, "positional argument"},
		{[]string{"sync", "--auto-join", "false", "--channels", "C1"}, "positional argument"},
		{[]string{"sync", "--with-media", "false", "--workspace", "T1"}, "positional argument"},
		{[]string{"sync", "--exclude-channels", "--channels=C1"}, "--exclude-channels needs a value"},
		{[]string{"sync", "--exclude-channels", "--channel=C1"}, "--exclude-channels needs a value"},
		{[]string{"sync", "--exclude-channels", "-channel=C1"}, "--exclude-channels needs a value"},
		{[]string{"sync", "--full", "-channels", "-workspace=T1"}, "--channels needs a value"},
		{[]string{"sync", "--workspace", "--auto-join=false"}, "--workspace needs a value"},
		{[]string{"mentions", "--target", "--workspace=T1"}, "--target needs a value"},
		{[]string{"sync", "--channels", " , "}, "--channels needs at least one channel"},
		{[]string{"sync", "--workspace="}, "--workspace needs a value"},
		{[]string{"tail", "--workspace", " "}, "--workspace needs a value"},
		{[]string{"watch", "--workspace="}, "--workspace needs a value"},
		{[]string{"tail", "extra", "--workspace", "T1"}, "positional argument"},
		{[]string{"watch", "extra", "--workspace", "T1"}, "positional argument"},
		{[]string{"report", "extra"}, "positional argument"},
		{[]string{"digest", "extra", "--workspace", "T1"}, "positional argument"},
		{[]string{"analytics", "digest", "extra", "--channel", "C1"}, "positional argument"},
		{[]string{"mentions", "extra", "--target", "U1"}, "positional argument"},
		{[]string{"users", "alice", "extra"}, "positional argument"},
		{[]string{"channels", "general", "--workspce", "T1"}, "flag provided but not defined: -workspce"},
	} {
		t.Run(tc.args[0], func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("HOME", dir)
			t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
			configPath := filepath.Join(dir, "config.toml")
			cfg := config.Default()
			cfg.DBPath = filepath.Join(dir, "archive.db")
			cfg.Slack.Desktop.Enabled = false
			cfg.Slack.Bot.Enabled = false
			cfg.Slack.User.Enabled = false
			require.NoError(t, cfg.Save(configPath))
			before, err := os.ReadFile(configPath)
			require.NoError(t, err)
			var output bytes.Buffer
			app := &App{Stdout: &output, Stderr: &output}
			err = app.Run(t.Context(), append([]string{"--config", configPath}, tc.args...))
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, output.String())
			require.NoFileExists(t, cfg.DBPath)
			after, err := os.ReadFile(configPath)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func TestEmptyChannelListsFailBeforeConfig(t *testing.T) {
	for _, option := range []string{"--channels", "--exclude-channels"} {
		var output bytes.Buffer
		app := &App{Stdout: &output, Stderr: &output}
		err := app.Run(t.Context(), []string{"--config", filepath.Join(t.TempDir(), "missing.toml"),
			"sync", option, " , ", option, "C1"})
		require.ErrorContains(t, err, option+" needs at least one channel")
		require.Empty(t, output.String())
	}
}

func TestSyncExplicitFlagLikeValue(t *testing.T) {
	t.Setenv("SLACRAWL_NO_UPDATE_CHECK", "1")
	var output bytes.Buffer
	app := &App{Stdout: &output, Stderr: &output}
	err := app.Run(t.Context(), []string{"--config", filepath.Join(t.TempDir(), "missing.toml"),
		"sync", "--full", "--exclude-channels=--channels", "--channels", "C1"})
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestSyncRejectsNonFiniteSinceBeforeOpeningStore(t *testing.T) {
	for _, since := range []string{"NaN", "nan", "Inf", "+Inf", "-Inf", "Infinity", "-Infinity"} {
		t.Run(since, func(t *testing.T) {
			root := t.TempDir()
			cfg := config.Default()
			cfg.DBPath = filepath.Join(root, "archive.db")
			cfg.CacheDir = filepath.Join(root, "cache")
			cfg.LogDir = filepath.Join(root, "logs")
			cfg.Slack.Desktop.Enabled = false
			configPath := filepath.Join(root, "config.toml")
			require.NoError(t, cfg.Save(configPath))
			var output bytes.Buffer
			app := &App{Stdout: &output, Stderr: &output}
			err := app.Run(context.Background(), []string{"--config", configPath, "sync", "--source", "wiretap", "--since=" + since})
			require.ErrorContains(t, err, "--since must be a slack timestamp or an RFC3339 time")
			_, err = os.Stat(cfg.DBPath)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}
