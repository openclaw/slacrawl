package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExpandPath(t *testing.T) {
	expanded, err := ExpandPath("~/tmp/slacrawl")
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(expanded))
}

func TestResolveTokens(t *testing.T) {
	t.Setenv("SLACK_BOT_TOKEN", "xoxb-test")
	t.Setenv("SLACK_APP_TOKEN", "xapp-test")
	t.Setenv("SLACK_USER_TOKEN", "xoxp-test")

	cfg := Default()
	tokens := cfg.ResolveTokens()
	require.Equal(t, "xoxb-test", tokens.Bot)
	require.Equal(t, "xapp-test", tokens.App)
	require.Equal(t, "xoxp-test", tokens.User)

	cfg.Slack.App.Enabled = false
	cfg.Slack.User.Enabled = false
	require.Equal(t, Tokens{Bot: "xoxb-test"}, cfg.ResolveTokens())
}

//nolint:gosec // Test values and environment variable names are not live secrets.
func TestResolveTokensForWorkspace(t *testing.T) {
	t.Setenv("SLACK_BOT_TOKEN", "xoxb-default")
	t.Setenv("SLACK_APP_TOKEN", "xapp-default")
	t.Setenv("SLACK_USER_TOKEN", "xoxp-default")
	t.Setenv("SLACK_ALPHA_BOT_TOKEN", "xoxb-alpha")
	t.Setenv("SLACK_ALPHA_APP_TOKEN", "xapp-alpha")
	t.Setenv("SLACK_ALPHA_USER_TOKEN", "xoxp-alpha")

	cfg := Default()
	cfg.Workspaces = []Workspace{{
		ID:           "TALPHA",
		BotTokenEnv:  "SLACK_ALPHA_BOT_TOKEN",
		AppTokenEnv:  "SLACK_ALPHA_APP_TOKEN",
		UserTokenEnv: "SLACK_ALPHA_USER_TOKEN",
	}}

	tokens := cfg.ResolveTokensForWorkspace("TALPHA")
	require.Equal(t, "xoxb-alpha", tokens.Bot)
	require.Equal(t, "xapp-alpha", tokens.App)
	require.Equal(t, "xoxp-alpha", tokens.User)
	require.Equal(t, "xoxb-default", cfg.ResolveTokensForWorkspace("TUNKNOWN").Bot)
}

func TestWorkspaceTokenPrecedence(t *testing.T) {
	cfg := Default()
	cfg.Workspaces = []Workspace{{
		ID:          "TALPHA",
		BotTokenEnv: "EXPLICIT_BOT",
		Slack:       SlackConfig{Bot: TokenConfig{TokenEnv: "NESTED_BOT"}},
	}}
	keys := []string{"EXPLICIT_BOT", "NESTED_BOT", "SLACK_TALPHA_BOT_TOKEN", "SLACK_BOT_TOKEN"}
	for _, key := range keys {
		t.Setenv(key, key)
	}
	cfg.Slack.Bot.Enabled = false
	require.Empty(t, cfg.ResolveTokensForWorkspace("TALPHA").Bot)
	cfg.Slack.Bot.Enabled = true
	for _, key := range keys {
		require.Equal(t, key, cfg.ResolveTokensForWorkspace("TALPHA").Bot)
		t.Setenv(key, "")
	}
	require.Empty(t, cfg.ResolveTokensForWorkspace("TALPHA").Bot)
}

func TestResolveTokensForWorkspaceUsesImplicitWorkspaceEnvNames(t *testing.T) {
	t.Setenv("SLACK_TALPHA_BOT_TOKEN", "xoxb-alpha")
	t.Setenv("SLACK_TALPHA_APP_TOKEN", "xapp-alpha")
	t.Setenv("SLACK_TALPHA_USER_TOKEN", "xoxp-alpha")

	cfg := Default()
	cfg.Workspaces = []Workspace{{ID: "TALPHA"}}

	tokens := cfg.ResolveTokensForWorkspace("TALPHA")
	require.Equal(t, "xoxb-alpha", tokens.Bot)
	require.Equal(t, "xapp-alpha", tokens.App)
	require.Equal(t, "xoxp-alpha", tokens.User)
}

func TestIncludeDMsRoundTrip(t *testing.T) {
	for _, value := range []*bool{nil, new(true), new(false)} {
		cfg := Default()
		cfg.Sync.IncludeDMs = value
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, cfg.Save(path))
		loaded, err := Load(path)
		require.NoError(t, err)
		require.Equal(t, value, loaded.Sync.IncludeDMs)
	}
}

func TestStarterConfigAcceptsAppendedTables(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, Default().Save(path))
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	body = append(body, `
[[workspaces]]
id = "T1"

[[providers]]
name = "archive"
command = "/usr/local/bin/archive-provider"
source_rank = 5
`...)
	require.NoError(t, os.WriteFile(path, body, 0o600))
	cfg, err := Load(path)
	require.NoError(t, err)
	require.Equal(t, []string{"T1"}, cfg.WorkspaceIDs())
	require.Len(t, cfg.Providers, 1)
	require.Equal(t, "archive", cfg.Providers[0].Name)
}

func TestSaveAndLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")

	cfg := Default()
	cfg.WorkspaceID = "T123"
	cfg.Share.Remote = "https://example.com/private/slacrawl.git"
	cfg.Slack.MCP.Enabled = true
	cfg.Slack.MCP.BaseURL = "https://mcp.example.test"
	cfg.Slack.MCP.AuthPath = filepath.Join(dir, "auth.json")
	cfg.Providers = []Provider{{
		Name: " Archive ", Command: filepath.Join(dir, "archive-provider"), Args: []string{"provide"},
		EnvAllowlist: []string{"ARCHIVE_CACHE_PATH", "ARCHIVE_CACHE_PATH"}, SourceRank: 5,
	}}
	require.NoError(t, cfg.Save(path))

	loaded, err := Load(path)
	require.NoError(t, err)
	require.Equal(t, "T123", loaded.WorkspaceID)
	require.True(t, loaded.Slack.MCP.Enabled)
	require.Equal(t, "https://mcp.example.test", loaded.Slack.MCP.BaseURL)
	require.True(t, filepath.IsAbs(loaded.Slack.MCP.AuthPath))
	require.Equal(t, 100, loaded.Slack.MCP.PageSize)
	require.Equal(t, 20, loaded.Slack.MCP.SearchLimit)
	require.True(t, filepath.IsAbs(loaded.DBPath))
	require.True(t, filepath.IsAbs(loaded.Share.RepoPath))
	require.Equal(t, "https://example.com/private/slacrawl.git", loaded.Share.Remote)
	require.Len(t, loaded.Providers, 1)
	require.Equal(t, "archive", loaded.Providers[0].Name)
	require.Equal(t, 1_000, loaded.Providers[0].BatchSize)
	require.Equal(t, []string{"ARCHIVE_CACHE_PATH"}, loaded.Providers[0].EnvAllowlist)
	provider, ok := loaded.Provider("ARCHIVE")
	require.True(t, ok)
	require.Equal(t, filepath.Join(dir, "archive-provider"), provider.Command)
}

func TestNormalizeRejectsUnsafeProviderConfig(t *testing.T) {
	tests := []struct {
		name     string
		provider Provider
		message  string
	}{
		{name: "relative command", provider: Provider{Name: "p", Command: "archive-provider", SourceRank: 5}, message: "absolute path"},
		{name: "priority one", provider: Provider{Name: "p", Command: "/bin/true", SourceRank: 1}, message: "greater than 2"},
		{name: "priority tie", provider: Provider{Name: "p", Command: "/bin/true", SourceRank: 2}, message: "greater than 2"},
		{name: "name", provider: Provider{Name: "bad:name", Command: "/bin/true", SourceRank: 5}, message: "must not contain"},
		{name: "batch", provider: Provider{Name: "p", Command: "/bin/true", SourceRank: 5, BatchSize: 100_001}, message: "between 1 and 100000"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := Default()
			cfg.Providers = []Provider{test.provider}
			require.ErrorContains(t, cfg.Normalize(), test.message)
		})
	}
}

func TestExpandPathMakesRelativePathsAbsolute(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)

	expanded, err := ExpandPath(filepath.Join("state", "slacrawl.db"))
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dir, "state", "slacrawl.db"), expanded)
}

func TestSaveAndLoadStdioMCPConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	cfg := Default()
	cfg.Slack.MCP.Transport = "stdio"
	cfg.Slack.MCP.Command = "npx"
	cfg.Slack.MCP.Args = []string{"-y", "@modelcontextprotocol/server-slack"}
	cfg.Slack.MCP.EnvAllowlist = []string{"SLACK_CUSTOM_TOKEN"}
	require.NoError(t, cfg.Save(path))

	loaded, err := Load(path)
	require.NoError(t, err)
	require.Equal(t, "stdio", loaded.Slack.MCP.Transport)
	require.Equal(t, "npx", loaded.Slack.MCP.Command)
	require.Equal(t, []string{"-y", "@modelcontextprotocol/server-slack"}, loaded.Slack.MCP.Args)
	require.Equal(t, []string{"SLACK_CUSTOM_TOKEN"}, loaded.Slack.MCP.EnvAllowlist)
}

func TestNormalizeRejectsStdioMCPWithoutCommand(t *testing.T) {
	cfg := Default()
	cfg.Slack.MCP.Transport = "stdio"
	cfg.Slack.MCP.Command = ""
	require.ErrorContains(t, cfg.Normalize(), "command is required")
}

func TestNormalizeRejectsMCPSearchLimitAboveConnectorMaximum(t *testing.T) {
	cfg := Default()
	cfg.Slack.MCP.SearchLimit = 21
	require.ErrorContains(t, cfg.Normalize(), "cannot exceed 20")
}

func TestNormalizeAllowsReferenceMCPSearchLimit(t *testing.T) {
	cfg := Default()
	cfg.Slack.MCP.Transport = "stdio"
	cfg.Slack.MCP.Command = "server-slack"
	cfg.Slack.MCP.SearchLimit = 100
	require.NoError(t, cfg.Normalize())
}

func TestDefaultConfigPath(t *testing.T) {
	path, err := DefaultConfigPath()
	require.NoError(t, err)
	home, err := os.UserHomeDir()
	require.NoError(t, err)
	require.Equal(t, filepath.Join(home, ".slacrawl", "config.toml"), path)
}

func TestNormalizeAutoDetectsDesktopPath(t *testing.T) {
	withRuntimeGOOS(t, "darwin")
	home := t.TempDir()
	t.Setenv("HOME", home)
	require.NoError(t, os.MkdirAll(filepath.Join(home, "Library", "Application Support", "Slack"), 0o750))

	cfg := Default()
	cfg.Slack.Desktop.Path = ""
	require.NoError(t, cfg.Normalize())
	require.Equal(t, filepath.Join(home, "Library", "Application Support", "Slack"), cfg.Slack.Desktop.Path)
}

func TestNormalizeAutoDetectsLinuxDesktopPathFromXDGConfigHome(t *testing.T) {
	withRuntimeGOOS(t, "linux")
	home := t.TempDir()
	xdgConfigHome := filepath.Join(home, ".xdg-config")
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", xdgConfigHome)
	require.NoError(t, os.MkdirAll(filepath.Join(xdgConfigHome, "Slack"), 0o750))

	cfg := Default()
	cfg.Slack.Desktop.Path = ""
	require.NoError(t, cfg.Normalize())
	require.Equal(t, filepath.Join(xdgConfigHome, "Slack"), cfg.Slack.Desktop.Path)
}

func TestNormalizeAutoDetectsLinuxDesktopPathFromHomeConfig(t *testing.T) {
	withRuntimeGOOS(t, "linux")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".missing-xdg-config"))
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".config", "Slack"), 0o750))

	cfg := Default()
	cfg.Slack.Desktop.Path = ""
	require.NoError(t, cfg.Normalize())
	require.Equal(t, filepath.Join(home, ".config", "Slack"), cfg.Slack.Desktop.Path)
}

func TestNormalizeIgnoresRelativeXDGConfigHome(t *testing.T) {
	withRuntimeGOOS(t, "linux")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", ".xdg-config")
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".config", "Slack"), 0o750))

	cfg := Default()
	cfg.Slack.Desktop.Path = ""
	require.NoError(t, cfg.Normalize())
	require.Equal(t, filepath.Join(home, ".config", "Slack"), cfg.Slack.Desktop.Path)
}

func TestNormalizeLeavesDesktopPathEmptyWhenNoInstallFound(t *testing.T) {
	withRuntimeGOOS(t, "linux")
	t.Setenv("HOME", t.TempDir())

	cfg := Default()
	cfg.Slack.Desktop.Path = ""
	require.NoError(t, cfg.Normalize())
	require.Empty(t, cfg.Slack.Desktop.Path)
}

func TestNormalizeSetsDefaultWorkspaceFromWorkspaceList(t *testing.T) {
	cfg := Default()
	cfg.Workspaces = []Workspace{
		{ID: "T123"},
		{ID: "T456", Default: true},
	}
	require.NoError(t, cfg.Normalize())
	require.Equal(t, "T456", cfg.WorkspaceID)
	require.Equal(t, []string{"T123", "T456"}, cfg.WorkspaceIDs())
}

func TestNormalizeTrimsExplicitWorkspaceID(t *testing.T) {
	cfg := Default()
	cfg.WorkspaceID = " T123 "
	cfg.Workspaces = []Workspace{{ID: "T123"}}
	require.NoError(t, cfg.Normalize())
	require.Equal(t, "T123", cfg.WorkspaceID)

	_, ok := cfg.Workspace(cfg.WorkspaceID)
	require.True(t, ok)
}

func TestEnsureRuntimeDirsCreatesShareParent(t *testing.T) {
	dir := t.TempDir()
	cfg := Default()
	cfg.DBPath = filepath.Join(dir, "state", "slacrawl.db")
	cfg.CacheDir = filepath.Join(dir, "cache")
	cfg.LogDir = filepath.Join(dir, "logs")
	cfg.Share.RepoPath = filepath.Join(dir, "repos", "share")
	require.NoError(t, EnsureRuntimeDirs(cfg))

	require.DirExists(t, filepath.Dir(cfg.DBPath))
	require.DirExists(t, cfg.CacheDir)
	require.DirExists(t, cfg.LogDir)
	require.DirExists(t, filepath.Dir(cfg.Share.RepoPath))
}

func withRuntimeGOOS(t *testing.T, goos string) {
	t.Helper()
	old := runtimeGOOS
	runtimeGOOS = goos
	t.Cleanup(func() {
		runtimeGOOS = old
	})
}

func TestNormalizeWindowsDesktopPath(t *testing.T) {
	withRuntimeGOOS(t, "windows")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	roaming := filepath.Join(home, "Redirected Roaming")
	local := filepath.Join(home, "Redirected Local")
	t.Setenv("APPDATA", roaming)
	t.Setenv("LOCALAPPDATA", local)

	check := func(want string) {
		t.Helper()
		cfg := Default()
		cfg.Slack.Desktop.Path = ""
		require.NoError(t, cfg.Normalize())
		require.Equal(t, want, cfg.Slack.Desktop.Path)
	}
	check("")
	msix := filepath.Join(local, "Packages", "com.tinyspeck.slackdesktop_8yrtsj140pw4g", "LocalCache", "Roaming", "Slack")
	require.NoError(t, os.MkdirAll(msix, 0o750))
	check(msix)
	require.NoError(t, os.Remove(msix))
	store := filepath.Join(local, "Packages", "91750D7E.Slack_8she8kybcnzg4", "LocalCache", "Roaming", "Slack")
	require.NoError(t, os.MkdirAll(store, 0o750))
	check(store)
	require.NoError(t, os.MkdirAll(roaming, 0o750))
	classic := filepath.Join(roaming, "Slack")
	require.NoError(t, os.WriteFile(classic, nil, 0o600))
	check(store)
	require.NoError(t, os.Remove(classic))
	require.NoError(t, os.Mkdir(classic, 0o750))
	check(store)
	require.NoError(t, os.Mkdir(msix, 0o750))
	check(msix)
	cache := func(dir, subdir string) {
		t.Helper()
		path := filepath.Join(dir, subdir)
		require.NoError(t, os.MkdirAll(path, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(path, "CURRENT"), []byte("MANIFEST-000001\n"), 0o600))
	}
	const indexed = "IndexedDB/https_app.slack.com_0.indexeddb.leveldb"
	require.NoError(t, os.MkdirAll(filepath.Join(msix, indexed), 0o750))
	cache(classic, "Local Storage/leveldb")
	check(classic)
	cache(store, indexed)
	check(store)
	cache(msix, indexed)
	check(msix)

	cfg := Default()
	cfg.Slack.Desktop.Path = store
	require.NoError(t, cfg.Normalize())
	require.Equal(t, store, cfg.Slack.Desktop.Path)
	cfg.Slack.Desktop = DesktopConfig{Enabled: false}
	require.NoError(t, cfg.Normalize())
	require.Empty(t, cfg.Slack.Desktop.Path)

	t.Setenv("APPDATA", "relative")
	t.Setenv("LOCALAPPDATA", "")
	fallback := filepath.Join(home, "AppData", "Roaming", "Slack")
	require.NoError(t, os.MkdirAll(fallback, 0o750))
	check(fallback)
}
