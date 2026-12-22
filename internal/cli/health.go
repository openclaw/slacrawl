package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/openclaw/crawlkit/control"
	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/share"
	"github.com/openclaw/slacrawl/internal/slackapi"
	"github.com/openclaw/slacrawl/internal/slackdesktop"
	"github.com/openclaw/slacrawl/internal/store"
)

func (a *command) runInit(ctx context.Context) error {
	fs := a.fs
	workspaceID := fs.String("workspace", "", "workspace id")
	dbPath := fs.String("db", "", "database path")
	if err := a.parse(ctx); err != nil {
		return err
	}

	cfg := config.Default()
	if *workspaceID != "" {
		cfg.WorkspaceID = *workspaceID
	}
	if *dbPath != "" {
		cfg.DBPath = *dbPath
	}
	if err := cfg.Normalize(); err != nil {
		return err
	}
	if err := cfg.Save(a.configPath); err != nil {
		return err
	}
	result := map[string]any{
		"config_path": a.configPath,
		"db_path":     cfg.DBPath,
	}
	return a.writeOutput("Init", result, a.format, true)
}

func (a *command) runDoctor(ctx context.Context) error {
	jsonOut := a.fs.Bool("json", false, "write doctor JSON")
	if err := a.parse(ctx); err != nil {
		return err
	}
	format := a.format
	if *jsonOut {
		format = FormatJSON
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	if cfg.Remote.Mode == "cloud" {
		return a.runRemoteHealth(ctx, cfg, "doctor", format)
	}
	tokens := cfg.ResolveTokens()
	diag, err := slackapi.NewWithOptions(tokens, a.apiURL, a.httpClient).WithDMPolicy(admission.FromConfig(cfg.Sync.IncludeDMs)).Doctor(ctx)
	if err != nil {
		return err
	}
	workspaceAPI, threadCoverage, err := a.workspaceDoctorReports(ctx, cfg, diag.ThreadCoverage)
	if err != nil {
		return err
	}
	desktop := slackdesktop.Source{Path: cfg.Slack.Desktop.Path, Available: false}
	if cfg.Slack.Desktop.Enabled {
		desktop, err = slackdesktop.Inspect(ctx, cfg.Slack.Desktop.Path)
		if err != nil {
			return err
		}
	}
	if threadCoverage == "" {
		threadCoverage = "partial"
	}

	var facts *store.APIThreadCoverageFacts
	if threadCoverage == "full" || diag.ThreadCoverage == "full" {
		facts = new(store.APIThreadCoverageFacts)
	}
	st, err := store.OpenReadOnly(cfg.DBPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if st != nil {
		defer st.Close()
	}
	local, err := a.localStatus(ctx, cfg, st, facts)
	if err != nil {
		return err
	}
	if facts != nil && (facts.ThreadWork || facts.IncompleteHistory) {
		threadCoverage = "partial"
		// Keep the global auth diagnosis when only named coverage was full.
		if diag.ThreadCoverage == "full" {
			diag.ThreadCoverageReason = "retained_api_history_work"
			if facts.ThreadWork {
				diag.ThreadCoverageReason = "retained_api_thread_work"
			}
		}
		diag.ThreadCoverage = threadCoverage
	}
	var channelSkips []map[string]any
	var tailState []store.SyncStateRow
	if st != nil {
		channelSkips, err = st.QueryReadOnly(ctx, `SELECT source_name, entity_type, entity_id, value
			FROM sync_state WHERE source_name IN ('api-bot', 'api-user') AND entity_type = 'channel_skip'
			ORDER BY updated_at DESC, entity_id ASC LIMIT 20`)
		if err != nil {
			return err
		}
		if channelSkips == nil {
			channelSkips = []map[string]any{}
		}
		tailState, err = st.ListSyncState(ctx, "tail", "", 20)
		if err != nil {
			return err
		}
	}

	report := map[string]any{
		"config_path":   a.configPath,
		"database_path": cfg.DBPath,
		"tokens": map[string]any{
			"bot_env":      cfg.Slack.Bot.TokenEnv,
			"app_env":      cfg.Slack.App.TokenEnv,
			"user_env":     cfg.Slack.User.TokenEnv,
			"bot_enabled":  cfg.Slack.Bot.Enabled,
			"app_enabled":  cfg.Slack.App.Enabled,
			"user_enabled": cfg.Slack.User.Enabled,
			"bot_set":      tokens.Bot != "",
			"app_set":      tokens.App != "",
			"user_set":     tokens.User != "",
		},
		"slack_api": diag,
		"mcp_source": map[string]any{
			"enabled":          cfg.Slack.MCP.Enabled,
			"transport":        cfg.Slack.MCP.Transport,
			"base_url":         cfg.Slack.MCP.BaseURL,
			"command":          cfg.Slack.MCP.Command,
			"connector_id":     cfg.Slack.MCP.ConnectorID,
			"token_env":        cfg.Slack.MCP.TokenEnv,
			"token_set":        strings.TrimSpace(os.Getenv(cfg.Slack.MCP.TokenEnv)) != "",
			"auth_path":        cfg.Slack.MCP.AuthPath,
			"auth_path_exists": pathExists(cfg.Slack.MCP.AuthPath),
		},
		"workspace_api":     workspaceAPI,
		"thread_coverage":   threadCoverage,
		"desktop_source":    desktop,
		"archive_profile":   local.ArchiveProfile,
		"share":             local.Share,
		"api_channel_skips": channelSkips,
		"tail_state":        tailState,
		"status":            local.Status,
		"fts_available":     true,
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.writeOutput("Doctor", report, format, true)
}

func (a *command) runStatus(ctx context.Context) error {
	jsonOut := a.fs.Bool("json", false, "write crawlkit status JSON")
	if err := a.parse(ctx); err != nil {
		return err
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	if cfg.Remote.Mode == "cloud" {
		format := a.format
		if *jsonOut {
			format = FormatJSON
		}
		return a.runRemoteHealth(ctx, cfg, "status", format)
	}
	st, err := store.OpenReadOnly(cfg.DBPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if st != nil {
		defer st.Close()
	}
	local, err := a.localStatus(ctx, cfg, st, nil)
	if err != nil {
		return err
	}
	// The command-local --json flag selects Crawlkit's status schema.
	if *jsonOut {
		return a.writeJSON(struct {
			control.Status
			NativeChanges *store.NativeChangeStatus `json:"native_changes,omitempty"`
		}{controlStatus(a.configPath, cfg, local.Status, local.Share), local.NativeChanges})
	}
	return a.writeOutput("Status", local, a.format, true)
}

func (a *App) localStatus(ctx context.Context, cfg config.Config, st *store.Store, facts *store.APIThreadCoverageFacts) (statusResponse, error) {
	if st == nil {
		return statusResponse{ArchiveProfile: archiveProfileFromConfig(cfg), Share: shareStateFromConfig(cfg)}, nil
	}
	var local statusResponse
	var err error
	if facts != nil {
		local.Status, *facts, err = st.StatusWithAPIThreadCoverage(ctx)
	} else {
		local.Status, err = st.Status(ctx)
	}
	if err != nil {
		return statusResponse{}, err
	}
	local.ArchiveProfile, err = a.buildArchiveProfile(ctx, cfg, st)
	if err != nil {
		return statusResponse{}, err
	}
	local.Share, err = a.buildShareState(ctx, cfg, st)
	return local, err
}

func (a *command) runMetadata(ctx context.Context) error {
	fs := a.fs
	format := a.format
	jsonOut := fs.Bool("json", false, "write crawlkit metadata JSON")
	formatFlag := fs.String("format", "", "output format: text, json, or log")
	if err := a.parse(ctx); err != nil {
		return err
	}
	if *jsonOut || flagWasSet(fs, "format") {
		parsed, err := resolveOutputFormat(*formatFlag, *jsonOut)
		if err != nil {
			return err
		}
		format = parsed
	}
	return a.writeOutput("Metadata", controlManifest(a.configPath), format, false)
}

func (a *App) workspaceDoctorReports(ctx context.Context, cfg config.Config, globalCoverage string) ([]map[string]any, string, error) {
	workspaceIDs := cfg.WorkspaceIDs()
	if len(workspaceIDs) == 0 {
		return nil, globalCoverage, nil
	}
	coverage := "full"
	reports := make([]map[string]any, 0, len(workspaceIDs))
	for _, workspaceID := range workspaceIDs {
		tokens := cfg.ResolveTokensForWorkspace(workspaceID)
		diag, err := slackapi.NewWithOptions(tokens, a.apiURL, a.httpClient).WithDMPolicy(admission.FromConfig(cfg.Sync.IncludeDMs)).Doctor(ctx)
		if err != nil {
			return nil, "", fmt.Errorf("doctor %s: %w", workspaceID, err)
		}
		if diag.ThreadCoverage != "full" {
			coverage = "partial"
		}
		reports = append(reports, map[string]any{
			"workspace_id": workspaceID,
			"tokens": map[string]any{
				"bot_set":  tokens.Bot != "",
				"app_set":  tokens.App != "",
				"user_set": tokens.User != "",
			},
			"slack_api": diag,
		})
	}
	return reports, coverage, nil
}

type statusResponse struct {
	store.Status
	ArchiveProfile archiveProfileResponse `json:"archive_profile"`
	Share          shareResponse          `json:"share"`
}

type archiveProfileResponse struct {
	Mode    string           `json:"mode"`
	Sources []sourceResponse `json:"sources"`
}

type sourceResponse struct {
	Name        string `json:"name"`
	Label       string `json:"label"`
	Enabled     bool   `json:"enabled"`
	Configured  bool   `json:"configured"`
	LastSeenAt  string `json:"last_seen_at,omitempty"`
	Messages    int64  `json:"messages"`
	SyncEntries int64  `json:"sync_entries"`
}

type shareResponse struct {
	Enabled                 bool       `json:"enabled"`
	AutoUpdate              bool       `json:"auto_update"`
	Remote                  string     `json:"remote,omitempty"`
	RepoPath                string     `json:"repo_path,omitempty"`
	Branch                  string     `json:"branch,omitempty"`
	StaleAfter              string     `json:"stale_after,omitempty"`
	LastImportAt            *time.Time `json:"last_import_at,omitempty"`
	LastManifestGeneratedAt *time.Time `json:"last_manifest_generated_at,omitempty"`
	NeedsImport             bool       `json:"needs_import"`
}

func archiveProfileFromConfig(cfg config.Config) archiveProfileResponse {
	sources := []sourceResponse{
		{
			Name:       "bot",
			Label:      "Slack API bot/user visibility",
			Enabled:    cfg.Slack.Bot.Enabled || cfg.Slack.User.Enabled,
			Configured: hasAPITokens(cfg),
		},
		{
			Name:       "wiretap",
			Label:      "Slack Desktop local cache visibility",
			Enabled:    cfg.Slack.Desktop.Enabled,
			Configured: strings.TrimSpace(cfg.Slack.Desktop.Path) != "",
		},
		{
			Name:       "mcp",
			Label:      "Slack MCP connector visibility",
			Enabled:    cfg.Slack.MCP.Enabled,
			Configured: mcpConfigured(cfg.Slack.MCP),
		},
		{
			Name:       "backup",
			Label:      "Git archive backup/restore",
			Enabled:    cfg.ShareEnabled(),
			Configured: strings.TrimSpace(cfg.Share.Remote) != "",
		},
	}
	return archiveProfileResponse{
		Mode:    "empty",
		Sources: sources,
	}
}

func mcpConfigured(cfg config.MCPConfig) bool {
	if strings.EqualFold(strings.TrimSpace(cfg.Transport), "stdio") {
		return strings.TrimSpace(cfg.Command) != ""
	}
	return strings.TrimSpace(cfg.BaseURL) != ""
}

func (a *App) buildArchiveProfile(ctx context.Context, cfg config.Config, st *store.Store) (archiveProfileResponse, error) {
	sources := archiveProfileFromConfig(cfg).Sources
	index := map[string]int{}
	for i := range sources {
		index[sources[i].Name] = i
	}

	syncRows, err := st.QueryReadOnly(ctx, `
select
  case
    when source_name in ('api-bot', 'api-user', 'tail') then 'bot'
    when source_name = 'desktop' or source_name like 'desktop-%' then 'wiretap'
    when source_name = 'share' then 'backup'
    else source_name
  end as source,
  coalesce(max(case
    when entity_type = 'thread_pending_v1' and source_name in ('api-user', 'mcp') then null
    when source_name = 'mcp' and entity_type = 'history_work_v1' then null
    else updated_at
  end), '') as last_seen_at,
  count(*) as sync_entries
from sync_state
where source_name != 'doctor'
  and not (entity_type = 'catalog_turn_v1' and source_name in ('api-bot', 'api-user'))
group by source
`)
	if err != nil {
		return archiveProfileResponse{}, err
	}
	for _, row := range syncRows {
		source := fmt.Sprint(row["source"])
		i, ok := index[source]
		if !ok {
			continue
		}
		sources[i].LastSeenAt = fmt.Sprint(row["last_seen_at"])
		count, ok := row["sync_entries"].(int64)
		if !ok {
			return archiveProfileResponse{}, errors.New("invalid sync entry count")
		}
		sources[i].SyncEntries = count
	}

	messageRows, err := st.QueryReadOnly(ctx, `
select
  case
    when source_name in ('api-bot', 'api-user') then 'bot'
    when source_name = 'desktop' or source_name like 'desktop-%' then 'wiretap'
    when source_name = 'slack-export' then 'import'
    else source_name
  end as source,
  count(*) as messages
from messages
group by source
`)
	if err != nil {
		return archiveProfileResponse{}, err
	}
	importMessages := int64(0)
	for _, row := range messageRows {
		source := fmt.Sprint(row["source"])
		count, ok := row["messages"].(int64)
		if !ok {
			return archiveProfileResponse{}, errors.New("invalid message count")
		}
		if source == "import" {
			importMessages += count
			continue
		}
		i, ok := index[source]
		if !ok {
			continue
		}
		sources[i].Messages = count
	}
	if importMessages > 0 {
		sources = append(sources, sourceResponse{
			Name:       "import",
			Label:      "Slack export import",
			Enabled:    true,
			Configured: true,
			Messages:   importMessages,
		})
	}

	return archiveProfileResponse{
		Mode:    archiveMode(sources),
		Sources: sources,
	}, nil
}

func hasAPITokens(cfg config.Config) bool {
	tokens := cfg.ResolveTokens()
	if tokens.Bot != "" || tokens.User != "" {
		return true
	}
	for _, workspaceID := range cfg.WorkspaceIDs() {
		tokens := cfg.ResolveTokensForWorkspace(workspaceID)
		if tokens.Bot != "" || tokens.User != "" {
			return true
		}
	}
	return false
}

func archiveMode(sources []sourceResponse) string {
	mode := "empty"
	for _, source := range sources {
		if source.Messages == 0 && source.LastSeenAt == "" && source.SyncEntries == 0 {
			continue
		}
		if mode != "empty" {
			return "hybrid"
		}
		mode = source.Name
	}
	return mode
}

func pathExists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	_, err := os.Stat(path)
	return err == nil
}

func shareStateFromConfig(cfg config.Config) shareResponse {
	return shareResponse{
		Enabled:    cfg.ShareEnabled(),
		AutoUpdate: cfg.Share.AutoUpdate,
		Remote:     cfg.Share.Remote,
		RepoPath:   cfg.Share.RepoPath,
		Branch:     cfg.Share.Branch,
		StaleAfter: cfg.Share.StaleAfter,
	}
}

func (a *App) buildShareState(ctx context.Context, cfg config.Config, st *store.Store) (shareResponse, error) {
	state := shareStateFromConfig(cfg)
	syncState, err := share.ReadSyncState(ctx, st)
	if err != nil {
		return shareResponse{}, err
	}
	if !syncState.LastImportAt.IsZero() {
		state.LastImportAt = new(syncState.LastImportAt)
	}
	if !syncState.LastManifestGeneratedAt.IsZero() {
		state.LastManifestGeneratedAt = new(syncState.LastManifestGeneratedAt)
	}
	if !cfg.ShareEnabled() {
		return state, nil
	}
	staleAfter, err := time.ParseDuration(cfg.Share.StaleAfter)
	if err != nil {
		return shareResponse{}, fmt.Errorf("invalid share.stale_after: %w", err)
	}
	state.NeedsImport = share.NeedsImport(ctx, st, staleAfter)
	return state, nil
}

func controlStatus(configPath string, cfg config.Config, status store.Status, shareState shareResponse) control.Status {
	counts := []control.Count{
		control.NewCount("workspaces", "Workspaces", int64(status.Workspaces)),
		control.NewCount("channels", "Channels", int64(status.Channels)),
		control.NewCount("users", "Users", int64(status.Users)),
		control.NewCount("messages", "Messages", int64(status.Messages)),
	}
	summary := fmt.Sprintf("%d messages across %d channels", status.Messages, status.Channels)
	state := control.NewStatus("slacrawl", summary)
	state.State = "current"
	state.ConfigPath = configPath
	state.DatabasePath = cfg.DBPath
	state.Counts = counts
	if !status.LastSyncAt.IsZero() {
		state.LastSyncAt = status.LastSyncAt.UTC().Format(time.RFC3339)
	}
	db := control.SQLiteDatabase("primary", "Slack archive", "archive", cfg.DBPath, true, counts)
	state.DatabaseBytes = db.Bytes
	state.WALBytes = fileSize(cfg.DBPath + "-wal")
	state.Databases = []control.Database{db}
	state.Share = &control.Share{
		Enabled:     shareState.Enabled,
		RepoPath:    shareState.RepoPath,
		Remote:      shareState.Remote,
		Branch:      shareState.Branch,
		NeedsUpdate: shareState.NeedsImport,
	}
	return state
}

func fileSize(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.Size()
}
