package config

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	crawlconfig "github.com/openclaw/crawlkit/config"
	"github.com/openclaw/crawlkit/remote"
)

const (
	defaultDirName               = ".slacrawl"
	macOSContainerDesktopPath    = "~/Library/Containers/com.tinyspeck.slackmacgap/Data/Library/Application Support/Slack"
	macOSDirectDesktopPath       = "~/Library/Application Support/Slack"
	linuxHomeDesktopPathTemplate = "~/.config/Slack"
)

var runtimeGOOS = runtime.GOOS

type Config struct {
	Remote      remote.Config `toml:"remote"`
	Version     int           `toml:"version"`
	WorkspaceID string        `toml:"workspace_id"`
	Workspaces  []Workspace   `toml:"workspaces,omitzero"` // Preserve explicit [] on save while leaving unset tables appendable.
	Providers   []Provider    `toml:"providers,omitzero"`
	DBPath      string        `toml:"db_path"`
	CacheDir    string        `toml:"cache_dir"`
	LogDir      string        `toml:"log_dir"`
	Slack       SlackConfig   `toml:"slack"`
	Sync        SyncConfig    `toml:"sync"`
	Search      SearchConfig  `toml:"search"`
	Share       ShareConfig   `toml:"share"`
}

type Provider struct {
	Name         string   `toml:"name"`
	Command      string   `toml:"command"`
	Args         []string `toml:"args"`
	EnvAllowlist []string `toml:"env_allowlist"`
	SourceRank   int      `toml:"source_rank"`
	BatchSize    int      `toml:"batch_size"`
}

type SlackConfig struct {
	Bot     TokenConfig   `toml:"bot"`
	App     TokenConfig   `toml:"app"`
	User    TokenConfig   `toml:"user"`
	Desktop DesktopConfig `toml:"desktop"`
	MCP     MCPConfig     `toml:"mcp"`
}

type Workspace struct {
	ID           string      `toml:"id"`
	Default      bool        `toml:"default"`
	BotTokenEnv  string      `toml:"bot_token_env"`
	AppTokenEnv  string      `toml:"app_token_env"`
	UserTokenEnv string      `toml:"user_token_env"`
	Slack        SlackConfig `toml:"slack"`
}

type TokenConfig struct {
	Enabled  bool   `toml:"enabled"`
	TokenEnv string `toml:"token_env"`
}

type DesktopConfig struct {
	Enabled       bool   `toml:"enabled"`
	Path          string `toml:"path"`
	IncludeDrafts *bool  `toml:"include_drafts"`
}

func (c DesktopConfig) IncludeDraftsResolved() bool {
	return c.IncludeDrafts == nil || *c.IncludeDrafts
}

type MCPConfig struct {
	Enabled         bool     `toml:"enabled"`
	Transport       string   `toml:"transport"`
	BaseURL         string   `toml:"base_url"`
	Command         string   `toml:"command"`
	Args            []string `toml:"args"`
	EnvAllowlist    []string `toml:"env_allowlist"`
	AuthPath        string   `toml:"auth_path"`
	TokenEnv        string   `toml:"token_env"`
	AccountIDEnv    string   `toml:"account_id_env"`
	ConnectorID     string   `toml:"connector_id"`
	ChannelTypes    string   `toml:"channel_types"`
	PageSize        int      `toml:"page_size"`
	SearchLimit     int      `toml:"search_limit"`
	MaxPages        int      `toml:"max_pages"`
	ProtocolVersion string   `toml:"protocol_version"`
}

type SyncConfig struct {
	Concurrency         int      `toml:"concurrency"`
	RepairEvery         string   `toml:"repair_every"`
	DesktopRefreshEvery string   `toml:"desktop_refresh_every"`
	FullHistory         bool     `toml:"full_history"`
	IncludeDMs          *bool    `toml:"include_dms"`
	AutoJoin            *bool    `toml:"auto_join"`
	ExcludeChannels     []string `toml:"exclude_channels"`
	FileMedia           *bool    `toml:"file_media"`
	MaxFileBytes        int64    `toml:"max_file_bytes"`
}

// AutoJoinResolved returns whether the bot should auto-join public channels
// it encounters during sync. Defaults to true for backwards compatibility.
func (s SyncConfig) AutoJoinResolved() bool {
	return s.AutoJoin == nil || *s.AutoJoin
}

type SearchConfig struct {
	DefaultMode string `toml:"default_mode"`
}

type ShareConfig struct {
	Remote     string `toml:"remote"`
	RepoPath   string `toml:"repo_path"`
	Branch     string `toml:"branch"`
	AutoUpdate bool   `toml:"auto_update"`
	StaleAfter string `toml:"stale_after"`
	Media      *bool  `toml:"media"`
}

type Tokens struct {
	Bot  string
	App  string
	User string
}

var appConfig = crawlconfig.App{Name: "slacrawl", BaseDir: "~/" + defaultDirName, LegacyBaseDir: "~/" + defaultDirName}

func Default() Config {
	paths, err := appConfig.DefaultPaths()
	if err != nil {
		base := "~/" + defaultDirName
		paths = crawlconfig.Paths{
			DBPath:   filepath.ToSlash(filepath.Join(base, "slacrawl.db")),
			CacheDir: filepath.ToSlash(filepath.Join(base, "cache")),
			LogDir:   filepath.ToSlash(filepath.Join(base, "logs")),
			ShareDir: filepath.ToSlash(filepath.Join(base, "share")),
		}
	}
	return Config{
		Version:  1,
		DBPath:   filepath.ToSlash(paths.DBPath),
		CacheDir: filepath.ToSlash(paths.CacheDir),
		LogDir:   filepath.ToSlash(paths.LogDir),
		Slack: SlackConfig{
			Bot:     TokenConfig{Enabled: true, TokenEnv: "SLACK_BOT_TOKEN"},
			App:     TokenConfig{Enabled: true, TokenEnv: "SLACK_APP_TOKEN"},
			User:    TokenConfig{Enabled: true, TokenEnv: "SLACK_USER_TOKEN"},
			Desktop: DesktopConfig{Enabled: true},
			MCP: MCPConfig{
				Enabled:         true,
				Transport:       "http",
				BaseURL:         "https://chatgpt.com/backend-api/wham/apps",
				AuthPath:        "~/.codex/auth.json",
				TokenEnv:        "CODEX_APPS_ACCESS_TOKEN",
				AccountIDEnv:    "CODEX_APPS_ACCOUNT_ID",
				ChannelTypes:    "public_channel,private_channel",
				PageSize:        100,
				SearchLimit:     20,
				MaxPages:        250,
				ProtocolVersion: "2025-03-26",
			},
		},
		Sync: SyncConfig{
			Concurrency:         4,
			RepairEvery:         "30m",
			DesktopRefreshEvery: "5m",
			FullHistory:         true,
			MaxFileBytes:        100 << 20,
		},
		Search: SearchConfig{
			DefaultMode: "auto",
		},
		Share: ShareConfig{
			RepoPath:   filepath.ToSlash(paths.ShareDir),
			Branch:     "main",
			AutoUpdate: true,
			StaleAfter: "15m",
		},
	}
}

func DefaultConfigPath() (string, error) {
	paths, err := appConfig.DefaultPaths()
	return paths.ConfigPath, err
}

func Load(path string) (Config, error) {
	cfg := Default()
	if err := crawlconfig.LoadTOML(path, &cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.Normalize(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Save(path string) error {
	if err := c.Normalize(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	return crawlconfig.WriteTOML(path, c, 0o600)
}

func (c *Config) Normalize() error {
	c.Remote.Normalize()
	if c.Remote.Mode != remote.ModeLocal && c.Remote.Mode != remote.ModeCloud {
		return errors.New("remote.mode must be local or cloud; no SQLite fallback is supported")
	}
	if c.Remote.Mode == remote.ModeCloud && (c.Remote.Endpoint == "" || c.Remote.Archive == "") {
		return errors.New("remote cloud mode requires endpoint and archive")
	}
	switch c.Remote.Auth.TokenSource {
	case "", "env", "keyring", "none":
	default:
		return errors.New("remote.auth.token_source must be env, keyring, or none")
	}

	defaults := Default()
	c.Version = cmp.Or(c.Version, defaults.Version)
	if c.Sync.Concurrency <= 0 {
		c.Sync.Concurrency = defaults.Sync.Concurrency
	}
	if c.Sync.MaxFileBytes <= 0 {
		c.Sync.MaxFileBytes = defaults.Sync.MaxFileBytes
	}
	c.Search.DefaultMode = cmp.Or(c.Search.DefaultMode, defaults.Search.DefaultMode)
	c.Share.RepoPath = cmp.Or(c.Share.RepoPath, defaults.Share.RepoPath)
	c.Share.Branch = cmp.Or(c.Share.Branch, defaults.Share.Branch)
	c.Share.StaleAfter = cmp.Or(c.Share.StaleAfter, defaults.Share.StaleAfter)
	c.Sync.DesktopRefreshEvery = cmp.Or(c.Sync.DesktopRefreshEvery, defaults.Sync.DesktopRefreshEvery)
	mcp := defaults.Slack.MCP
	c.Slack.MCP.Transport = cmp.Or(c.Slack.MCP.Transport, mcp.Transport)
	c.Slack.MCP.Transport = strings.ToLower(strings.TrimSpace(c.Slack.MCP.Transport))
	if c.Slack.MCP.Transport != "http" && c.Slack.MCP.Transport != "stdio" {
		return fmt.Errorf("slack.mcp.transport must be http or stdio, got %q", c.Slack.MCP.Transport)
	}
	c.Slack.MCP.BaseURL = cmp.Or(c.Slack.MCP.BaseURL, mcp.BaseURL)
	if c.Slack.MCP.Transport == "stdio" && strings.TrimSpace(c.Slack.MCP.Command) == "" {
		return errors.New("slack.mcp.command is required for stdio transport")
	}
	c.Slack.MCP.EnvAllowlist = normalizeStringList(c.Slack.MCP.EnvAllowlist)
	c.Slack.MCP.AuthPath = cmp.Or(c.Slack.MCP.AuthPath, mcp.AuthPath)
	c.Slack.MCP.TokenEnv = cmp.Or(c.Slack.MCP.TokenEnv, mcp.TokenEnv)
	c.Slack.MCP.AccountIDEnv = cmp.Or(c.Slack.MCP.AccountIDEnv, mcp.AccountIDEnv)
	c.Slack.MCP.ChannelTypes = cmp.Or(c.Slack.MCP.ChannelTypes, mcp.ChannelTypes)
	if c.Slack.MCP.PageSize <= 0 {
		c.Slack.MCP.PageSize = mcp.PageSize
	}
	if c.Slack.MCP.SearchLimit <= 0 {
		c.Slack.MCP.SearchLimit = mcp.SearchLimit
	}
	if c.Slack.MCP.Transport == "http" && c.Slack.MCP.SearchLimit > 20 {
		return errors.New("slack.mcp.search_limit cannot exceed 20")
	}
	if c.Slack.MCP.MaxPages < 0 {
		return errors.New("slack.mcp.max_pages cannot be negative")
	}
	c.Slack.MCP.ProtocolVersion = cmp.Or(c.Slack.MCP.ProtocolVersion, mcp.ProtocolVersion)
	if c.Slack.Desktop.Enabled && strings.TrimSpace(c.Slack.Desktop.Path) == "" {
		detected, err := DetectDesktopPath()
		if err != nil {
			return err
		}
		c.Slack.Desktop.Path = detected
	}

	paths := []*string{&c.DBPath, &c.CacheDir, &c.LogDir, &c.Slack.Desktop.Path, &c.Slack.MCP.AuthPath, &c.Share.RepoPath}
	for _, candidate := range paths {
		expanded, err := ExpandPath(*candidate)
		if err != nil {
			return err
		}
		*candidate = expanded
	}
	for i := range c.Workspaces {
		if strings.TrimSpace(c.Workspaces[i].ID) == "" {
			return fmt.Errorf("workspaces[%d].id is required", i)
		}
		c.Workspaces[i].ID = strings.TrimSpace(c.Workspaces[i].ID)
	}
	providerNames := make(map[string]struct{}, len(c.Providers))
	for i := range c.Providers {
		provider := &c.Providers[i]
		provider.Name = strings.ToLower(strings.TrimSpace(provider.Name))
		if provider.Name == "" {
			return fmt.Errorf("providers[%d].name is required", i)
		}
		if strings.ContainsAny(provider.Name, ":/\\\t\r\n ") {
			return fmt.Errorf("providers[%d].name %q must not contain whitespace, slashes, or colons", i, provider.Name)
		}
		if _, exists := providerNames[provider.Name]; exists {
			return fmt.Errorf("duplicate provider name %q", provider.Name)
		}
		providerNames[provider.Name] = struct{}{}
		provider.Command = crawlconfig.ExpandHome(strings.TrimSpace(provider.Command))
		if provider.Command == "" {
			return fmt.Errorf("providers[%d].command is required", i)
		}
		if !filepath.IsAbs(provider.Command) {
			return fmt.Errorf("providers[%d].command must be an absolute path", i)
		}
		provider.Command = filepath.Clean(provider.Command)
		provider.EnvAllowlist = normalizeStringList(provider.EnvAllowlist)
		if provider.SourceRank <= 2 {
			return fmt.Errorf("providers[%d].source_rank must be greater than 2", i)
		}
		if provider.BatchSize == 0 {
			provider.BatchSize = 1_000
		}
		if provider.BatchSize < 1 || provider.BatchSize > 100_000 {
			return fmt.Errorf("providers[%d].batch_size must be between 1 and 100000", i)
		}
	}
	c.WorkspaceID = c.DefaultWorkspaceID()
	return nil
}

func (c Config) Provider(name string) (Provider, bool) {
	name = strings.ToLower(strings.TrimSpace(name))
	for _, provider := range c.Providers {
		if provider.Name == name {
			return provider, true
		}
	}
	return Provider{}, false
}

func normalizeStringList(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]bool{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || seen[value] {
			continue
		}
		seen[value] = true
		out = append(out, value)
	}
	return out
}

func ExpandPath(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	expanded := filepath.Clean(crawlconfig.ExpandHome(path))
	if filepath.IsAbs(expanded) {
		return expanded, nil
	}
	return filepath.Abs(expanded)
}

func (c Config) ResolveTokens() Tokens {
	return Tokens{Bot: c.Slack.Bot.resolve(), App: c.Slack.App.resolve(), User: c.Slack.User.resolve()}
}

func (c Config) ResolveTokensForWorkspace(workspaceID string) Tokens {
	w, ok := c.Workspace(workspaceID)
	if !ok || workspaceID == "" {
		return c.ResolveTokens()
	}
	prefix := "SLACK_" + sanitizeEnvSegment(w.ID) + "_"
	return Tokens{
		Bot:  c.Slack.Bot.resolve(w.BotTokenEnv, w.Slack.Bot.TokenEnv, prefix+"BOT_TOKEN"),
		App:  c.Slack.App.resolve(w.AppTokenEnv, w.Slack.App.TokenEnv, prefix+"APP_TOKEN"),
		User: c.Slack.User.resolve(w.UserTokenEnv, w.Slack.User.TokenEnv, prefix+"USER_TOKEN"),
	}
}

func (c TokenConfig) resolve(overrides ...string) string {
	if !c.Enabled {
		return ""
	}
	for _, name := range overrides {
		if name != "" {
			if value := os.Getenv(name); value != "" {
				return value
			}
		}
	}
	return os.Getenv(c.TokenEnv)
}

func (c Config) Workspace(workspaceID string) (Workspace, bool) {
	for _, workspace := range c.Workspaces {
		if workspace.ID == workspaceID {
			return workspace, true
		}
	}
	return Workspace{}, false
}

func (c Config) DefaultWorkspaceID() string {
	if id := strings.TrimSpace(c.WorkspaceID); id != "" {
		return id
	}
	for _, workspace := range c.Workspaces {
		if workspace.Default {
			return workspace.ID
		}
	}
	if len(c.Workspaces) == 1 {
		return c.Workspaces[0].ID
	}
	return ""
}

func (c Config) WorkspaceIDs() []string {
	ids := make([]string, 0, len(c.Workspaces))
	for _, workspace := range c.Workspaces {
		ids = append(ids, workspace.ID)
	}
	return ids
}

func (c Config) ShareEnabled() bool {
	return strings.TrimSpace(c.Share.Remote) != ""
}

func (c Config) FileMediaEnabled() bool {
	return c.Sync.FileMedia != nil && *c.Sync.FileMedia
}

func (c Config) ShareMediaEnabled() bool {
	return c.Share.Media == nil || *c.Share.Media
}

func EnsureRuntimeDirs(c Config) error {
	paths := []string{
		filepath.Dir(c.DBPath),
		c.CacheDir,
		c.LogDir,
		filepath.Dir(c.Share.RepoPath),
	}
	for _, raw := range paths {
		path, err := ExpandPath(raw)
		if err != nil {
			return err
		}
		if path == "" {
			continue
		}
		if err := os.MkdirAll(path, 0o750); err != nil {
			return err
		}
	}
	return nil
}

func sanitizeEnvSegment(value string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(strings.TrimSpace(value)) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	return b.String()
}

func DetectDesktopPath() (string, error) {
	candidates := desktopPathCandidates()
	var first, localStorage string
	for _, candidate := range candidates {
		expanded, err := ExpandPath(candidate)
		if err != nil {
			return "", err
		}
		if info, err := os.Stat(expanded); err == nil && info.IsDir() {
			if runtimeGOOS != "windows" {
				return expanded, nil
			}
			first = cmp.Or(first, expanded)
			// Prefer Slack's IndexedDB over a partial or empty migrated profile.
			if hasLevelDB(expanded, "IndexedDB/https_app.slack.com_0.indexeddb.leveldb") {
				return expanded, nil
			}
			if localStorage == "" && hasLevelDB(expanded, "Local Storage/leveldb") {
				localStorage = expanded
			}
		}
	}
	return cmp.Or(localStorage, first), nil
}

func hasLevelDB(root, subdir string) bool {
	info, err := os.Stat(filepath.Join(root, subdir, "CURRENT"))
	return err == nil && info.Mode().IsRegular() && info.Size() > 0
}

func desktopPathCandidates() []string {
	switch runtimeGOOS {
	case "darwin":
		return []string{macOSContainerDesktopPath, macOSDirectDesktopPath}
	case "windows":
		home, _ := os.UserHomeDir()
		var candidates []string
		// After an MSIX migration the old roaming directory can remain.
		if local := windowsAppData("LOCALAPPDATA", home, "Local"); local != "" {
			for _, pkg := range []string{"com.tinyspeck.slackdesktop_8yrtsj140pw4g", "91750D7E.Slack_8she8kybcnzg4"} {
				candidates = append(candidates, filepath.Join(local, "Packages", pkg, "LocalCache", "Roaming", "Slack"))
			}
		}
		if roaming := windowsAppData("APPDATA", home, "Roaming"); roaming != "" {
			candidates = append(candidates, filepath.Join(roaming, "Slack"))
		}
		return candidates
	case "linux":
		if xdgConfigHome := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); filepath.IsAbs(xdgConfigHome) {
			return []string{filepath.Join(xdgConfigHome, "Slack"), linuxHomeDesktopPathTemplate}
		}
		return []string{linuxHomeDesktopPathTemplate}
	default:
		return nil
	}
}

func windowsAppData(variable, home, fallback string) string {
	if dir := strings.TrimSpace(os.Getenv(variable)); filepath.IsAbs(dir) {
		return dir
	}
	if filepath.IsAbs(home) {
		return filepath.Join(home, "AppData", fallback)
	}
	return ""
}

func Redact(value string) string {
	if value == "" {
		return ""
	}
	if len(value) <= 8 {
		return "****"
	}
	return value[:4] + "…" + value[len(value)-4:]
}
