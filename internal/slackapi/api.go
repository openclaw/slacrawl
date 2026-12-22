package slackapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
)

const (
	SourceUser = "api-user"
	SourceBot  = "api-bot"

	// defaultHTTPTimeout bounds Slack API HTTP when NewWithOptions gets a nil client.
	defaultHTTPTimeout = 60 * time.Second
)

func defaultHTTPClient() *http.Client {
	return &http.Client{Timeout: defaultHTTPTimeout}
}

type Diagnostics struct {
	BotConfigured        bool   `json:"bot_configured"`
	AppConfigured        bool   `json:"app_configured"`
	UserConfigured       bool   `json:"user_configured"`
	ThreadCoverage       string `json:"thread_coverage"`
	ThreadCoverageReason string `json:"thread_coverage_reason,omitempty"`
	DMsIncluded          bool   `json:"dms_included"`
	DMsMissingScope      string `json:"dms_missing_scope,omitempty"`
	DMProbeError         string `json:"dm_probe_error,omitempty"`
	BotAuthTeamID        string `json:"bot_auth_team_id,omitempty"`
	BotAuthTeam          string `json:"bot_auth_team,omitempty"`
	UserAuthAvailable    bool   `json:"user_auth_available"`
	UserAuthError        string `json:"user_auth_error,omitempty"`
	AppTailAvailable     bool   `json:"app_tail_available"`
}

type SyncOptions struct {
	WorkspaceID      string
	Channels         []string
	ExcludeChannels  []string
	Since            string
	Full             bool
	LatestOnly       bool
	Incremental      bool
	Concurrency      int
	AutoJoin         *bool
	enforceRetention bool
	ordinarySync     bool
}

type Client struct {
	bot          *slack.Client
	tokens       config.Tokens
	appToken     string
	apiURL       string
	httpClient   *http.Client
	dmPolicy     admission.DMPolicy
	pauses       *sync.Map
	pauseDir     string
	run          *syncRun
	sleep        func(context.Context, time.Duration) error
	now          func() time.Time
	socketModeFn func(*slack.Client) socketModeRunner
	logger       *slog.Logger
}

func New(tokens config.Tokens) *Client {
	return NewWithOptions(tokens, "", nil)
}

func NewWithOptions(tokens config.Tokens, apiURL string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = defaultHTTPClient()
	}
	client := &Client{
		tokens:     tokens,
		appToken:   tokens.App,
		apiURL:     slack.APIURL,
		httpClient: httpClient,
		pauses:     new(sync.Map),
		sleep:      sleepContext,
		now:        func() time.Time { return time.Now().UTC() },
	}
	if apiURL != "" {
		client.apiURL = apiURL
	}

	if client.apiURL == slack.APIURL {
		if dir, err := os.UserCacheDir(); err == nil {
			client.pauseDir = filepath.Join(dir, "slacrawl", "rate-limits")
		}
	}

	if tokens.Bot != "" {
		var options []slack.Option
		if apiURL != "" {
			options = append(options, slack.OptionAPIURL(apiURL))
		}
		options = append(options, slack.OptionHTTPClient(httpClient))
		if tokens.App != "" {
			options = append(options, slack.OptionAppLevelToken(tokens.App))
		}
		client.bot = slack.New(tokens.Bot, options...)
	}
	client.socketModeFn = func(api *slack.Client) socketModeRunner {
		return managedSocketMode{client: socketmode.New(api)}
	}
	return client
}

func (c *Client) WithDMPolicy(policy admission.DMPolicy) *Client {
	c.dmPolicy = policy
	return c
}

func (c *Client) WithLogger(logger *slog.Logger) *Client {
	c.logger = logger
	return c
}

func (c *Client) Doctor(ctx context.Context) (Diagnostics, error) {
	diag := Diagnostics{
		BotConfigured:  c.tokens.Bot != "",
		AppConfigured:  c.tokens.App != "",
		UserConfigured: c.tokens.User != "",
		ThreadCoverage: "partial",
	}
	if err := ctx.Err(); err != nil {
		return diag, err
	}
	if c.bot != nil {
		resp, err := c.authTest(ctx, c.tokens.Bot)
		if ctx.Err() != nil {
			return diag, ctx.Err()
		}
		if err != nil {
			return diag, err
		}
		workspaceID, err := authenticatedWorkspaceID(resp, "")
		if err != nil {
			return diag, err
		}
		diag.BotAuthTeamID = workspaceID
		diag.BotAuthTeam = resp.Team
		diag.AppTailAvailable = c.tokens.App != ""
	}

	if c.tokens.User != "" {
		userAuth, err := c.authTest(ctx, c.tokens.User)
		if ctx.Err() != nil {
			return diag, ctx.Err()
		}
		var workspaceID string
		if err == nil {
			workspaceID, err = authenticatedWorkspaceID(userAuth, diag.BotAuthTeamID)
		}
		if err == nil {
			diag.UserAuthAvailable = true
			diag.ThreadCoverage = "full"
			if c.dmPolicy.Enabled(c.tokens.User != "") {
				diag.DMsIncluded = true
				diag.DMsMissingScope, diag.DMProbeError, err = c.probeDMAccess(ctx, workspaceID)
				if err != nil {
					return diag, err
				}
			}
		} else {
			diag.UserAuthError = err.Error()
		}
	}
	return diag, ctx.Err()
}

type syncRun struct {
	budget     syncWaitBudget
	selected   int64
	completed  atomic.Int64
	incomplete error
}

func (c Client) Sync(ctx context.Context, st *store.Store, opts SyncOptions) error {
	// Copy the client so concurrent invocations share pauses but not progress.
	c.run = new(syncRun)
	err := c.syncWorkspace(ctx, st, opts)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if rateLimitExceeded(c.run.incomplete) && !rateLimitExceeded(err) {
		err = errors.Join(c.run.incomplete, err)
	}
	if !rateLimitExceeded(err) {
		return err
	}
	if c.run.selected == 0 {
		return fmt.Errorf("channel count unavailable: %w", err)
	}
	return fmt.Errorf("%d of %d channels incomplete: %w", c.run.selected-c.run.completed.Load(), c.run.selected, err)
}

func (c *Client) syncWorkspace(ctx context.Context, st *store.Store, opts SyncOptions) (runErr error) {
	// Empty Since alone also describes Tail repair; only ordinary Sync owns
	// the durable retained-thread backlog.
	opts.ordinarySync = true
	// Selection is invocation-local: Tail and its repair path still own the bot.
	source := channelSyncSource{
		token: c.tokens.Bot, sourceName: SourceBot,
		sourceRank: 2, allowJoin: syncAutoJoin(opts),
	}
	if source.token == "" {
		source = channelSyncSource{
			token: c.tokens.User, sourceName: SourceUser, sourceRank: 1,
		}
	}
	if source.token == "" {
		return errors.New("SLACK_BOT_TOKEN or SLACK_USER_TOKEN is required for api sync")
	}

	auth, err := c.authTest(ctx, source.token)
	if err != nil {
		return err
	}
	workspaceID, err := authenticatedWorkspaceID(auth, opts.WorkspaceID)
	if err != nil {
		return err
	}
	replies := threadSyncSource{}
	userRepliesAvailable := source.sourceName == SourceUser
	if !userRepliesAvailable {
		userRepliesAvailable, err = c.userAuthAvailable(ctx, workspaceID)
		if rateLimitExceeded(err) {
			// Bot history is independent. No reply credential may substitute
			// for the configured user, and the workspace must still fail.
			replies.blocked = err
			c.run.incomplete = err
		} else if err != nil {
			return err
		}
	}

	if userRepliesAvailable {
		replies = threadSyncSource{token: c.tokens.User, sourceName: SourceUser, sourceRank: 1}
	} else if c.tokens.User == "" {
		// Bot replies use the already authenticated workspace. A rejected
		// configured user credential must not silently change reply identity.
		replies = threadSyncSource{token: source.token, sourceName: source.sourceName, sourceRank: source.sourceRank}
	}

	now := c.now()
	if err := st.UpsertWorkspace(ctx, store.Workspace{
		ID:           workspaceID,
		Name:         auth.Team,
		EnterpriseID: auth.EnterpriseID,
		RawJSON:      store.MarshalRaw(auth),
		UpdatedAt:    now,
	}); err != nil {
		return err
	}
	threadRepliesSkipped := newThreadSkipTracker()
	source.threadSkip = threadRepliesSkipped

	allow := make(map[string]struct{}, len(opts.Channels))
	for _, id := range opts.Channels {
		allow[id] = struct{}{}
	}
	excluded := excludedChannelNames(opts.ExcludeChannels)
	hints, err := st.APIHistoryHints(ctx, source.sourceName, workspaceID, opts.Since)
	if err != nil {
		return err
	}
	includeDMs := c.dmPolicy.Enabled(c.tokens.User != "") && userRepliesAvailable && c.tokens.User != ""
	dmHints := hints
	var turn string
	var discoveryBlocked bool
	if includeDMs {
		if source.sourceName != SourceUser {
			dmHints, err = st.APIHistoryHints(ctx, SourceUser, workspaceID, opts.Since)
			if err != nil {
				return err
			}
		}
		key := catalogScope(workspaceID, opts)
		turn, err = st.GetSyncState(ctx, source.sourceName, catalogTurn, key)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if turn != "" {
			if err := st.DeleteSyncState(ctx, source.sourceName, catalogTurn, key); err != nil {
				return err
			}
		}
		// Discovery has no channel checkpoint. Alternate the first catalog
		// on repeated exhaustion, even when the OS cache is unavailable.
		defer func() {
			if ctx.Err() != nil || (!rateLimitExceeded(runErr) && !rateLimitExceeded(c.run.incomplete)) {
				return
			}
			next := "primary"
			if turn != "dms" && (discoveryBlocked || turn == "primary") {
				next = "dms"
			}
			if err := st.SetSyncState(ctx, source.sourceName, catalogTurn, key, next); err != nil {
				runErr = errors.Join(runErr, err)
			}
		}()
	}
	discoveryFirst := turn == "dms"

	var primary channelQueue
	loadPrimary := sync.OnceValue(func() error {
		channels, err := c.fetchChannelsWithToken(ctx, source.token, workspaceID)
		if err != nil {
			return err
		}
		selected := make([]slack.Channel, 0, len(channels))
		for _, ch := range channels {
			if _, ok := allow[ch.ID]; len(allow) > 0 && !ok {
				continue
			}
			if !channelExcluded(ch, excluded) {
				selected = append(selected, ch)
			}
		}
		selected, historyOptions, err := c.prepareChannels(ctx, st, workspaceID, selected, opts, source, hints)
		if err != nil {
			return err
		}
		primary = channelQueue{channels: selected, hints: hints, run: func(batch []slack.Channel) error {
			return c.syncChannelsWithSource(ctx, st, workspaceID, batch, opts, historyOptions, now, replies, source)
		}}
		return nil
	})
	if !discoveryFirst {
		if err := loadPrimary(); err != nil {
			if !includeDMs || source.sourceName != SourceBot || !rateLimitExceeded(err) {
				return err
			}
			c.run.incomplete = fmt.Errorf("primary channel catalog incomplete: %w", err)
		}
		if !includeDMs {
			if err := primary.drain(len(primary.channels)); err != nil {
				return err
			}
			if c.run.incomplete != nil {
				return c.run.incomplete
			}
		} else {
			priorityHints := dmHints
			if turn == "primary" {
				priorityHints = nil
			}
			if err := primary.beforeDiscovery(priorityHints, allow, excluded); err != nil {
				return err
			}
		}
	}

	// A directory or DM failure need not block primary history. Keep
	// the original error and the same workspace wait budget.
	beforeRefreshFailure := func(err error) error {
		if ctx.Err() == nil {
			if loadErr := loadPrimary(); loadErr != nil {
				return errors.Join(err, loadErr)
			}
			if refreshErr := primary.drain(len(primary.channels)); refreshErr != nil {
				return errors.Join(err, refreshErr)
			}
		}
		return err
	}
	discoveryFailure := func(err error) error {
		discoveryBlocked = rateLimitExceeded(err)
		return beforeRefreshFailure(err)
	}
	users, err := c.getUsers(ctx, source.token)
	directoryLimited := rateLimitExceeded(err)
	if err != nil {
		// Name exclusions need the current directory. Without exclusions
		// authenticated DM IDs suffice, but preserve richer stored metadata.
		if !directoryLimited || !includeDMs || len(excluded) > 0 {
			return discoveryFailure(err)
		}
		discoveryBlocked = true
		c.run.incomplete = err
	}
	var dmQueue channelQueue
	dmCatalogComplete := false
	if includeDMs {
		dms, err := c.fetchDMs(ctx, workspaceID, threadRepliesSkipped)
		if err != nil {
			if !isMissingScopeError(err) {
				return discoveryFailure(err)
			}
			threadRepliesSkipped.RecordOmission()
			if setErr := st.SetSyncState(ctx, SourceUser, "dms", workspaceID, "missing_scope"); setErr != nil {
				return setErr
			}
		} else {
			userByID := make(map[string]slack.User, len(users))
			for _, user := range users {
				userByID[user.ID] = user
			}
			selectedDMs := make([]slack.Channel, 0, len(dms))
			for _, channel := range dms {
				if _, ok := allow[channel.ID]; len(allow) > 0 && !ok {
					continue
				}
				channel.Name = dmChannelName(channel, userByID)
				if !channelExcluded(channel, excluded) {
					selectedDMs = append(selectedDMs, channel)
				}
			}
			dmSource := channelSyncSource{
				token:            c.tokens.User,
				sourceName:       SourceUser,
				sourceRank:       1,
				skipMissingScope: true,
				preserveMetadata: directoryLimited,
				threadSkip:       threadRepliesSkipped,
			}
			selectedDMs, dmOptions, err := c.prepareChannels(ctx, st, workspaceID, selectedDMs, opts, dmSource, dmHints)
			if err != nil {
				return beforeRefreshFailure(err)
			}
			dmCatalogComplete = true
			dmQueue = channelQueue{channels: selectedDMs, hints: dmHints, run: func(batch []slack.Channel) error {
				if err := c.syncChannelsWithSource(ctx, st, workspaceID, batch, opts, dmOptions, now, replies, dmSource); err != nil {
					return beforeRefreshFailure(err)
				}
				return nil
			}}
		}
	}
	if discoveryFirst {
		// Even the primary catalog can exhaust the same method budget.
		if err := dmQueue.drain(len(dmQueue.channels)); err != nil {
			return err
		}
		if err := loadPrimary(); err != nil {
			return err
		}
	}
	if err := refreshByAge(&primary, &dmQueue); err != nil {
		return err
	}
	if c.run.incomplete != nil {
		return c.run.incomplete
	}
	if includeDMs && users == nil {
		users, err = c.getUsers(ctx, source.token)
		if err != nil {
			return err
		}
	}
	for _, user := range users {
		if _, err := c.skipUserCollision(ctx, st, workspaceID, user, now); err != nil {
			return err
		}
	}

	publication := store.APIThreadCoveragePublication{
		FullEligible: userRepliesAvailable && !threadRepliesSkipped.Skipped() && !threadRepliesSkipped.Omitted(),
	}
	// Only an unrestricted scan of both catalogs can retire unknown legacy
	// skips. Scoped runs still clear individual successfully completed threads.
	if publication.FullEligible && opts.Full && opts.Since == "" && len(opts.Channels) == 0 && len(excluded) == 0 && dmCatalogComplete {
		publication.CleanupWorkspaceID = workspaceID
	}
	if err := st.PublishAPIThreadCoverage(ctx, publication); err != nil {
		return err
	}
	return st.SetSyncState(ctx, source.sourceName, "workspace", workspaceID, now.Format(time.RFC3339))
}

func (c *Client) fetchChannels(ctx context.Context, workspaceID string) ([]slack.Channel, error) {
	return c.fetchChannelsWithToken(ctx, c.tokens.Bot, workspaceID)
}

func (c *Client) fetchChannelsWithToken(ctx context.Context, token string, workspaceID string) ([]slack.Channel, error) {
	var (
		cursor   string
		channels []slack.Channel
		seen     = map[string]bool{}
	)
	for {
		page, nextCursor, err := c.getConversations(ctx, token, &slack.GetConversationsParameters{
			Cursor:          cursor,
			ExcludeArchived: false,
			Limit:           200,
			Types:           []string{"public_channel", "private_channel"},
			TeamID:          workspaceID,
		})
		if err != nil {
			return nil, err
		}
		channels = append(channels, page...)
		if nextCursor == "" {
			return channels, nil
		}
		if seen[nextCursor] {
			return nil, errors.New("conversations.list repeated cursor")
		}
		seen[nextCursor] = true
		cursor = nextCursor
	}
}

func authenticatedWorkspaceID(auth *slack.AuthTestResponse, requested string) (string, error) {
	authTeamID := strings.TrimSpace(auth.TeamID)
	if authTeamID == "" {
		return "", errors.New("auth.test did not identify a workspace; use a workspace-scoped bot or user token")
	}
	requested = strings.TrimSpace(requested)
	if requested != "" {
		if authTeamID != requested {
			return "", fmt.Errorf("authenticated workspace %s does not match requested workspace %s", authTeamID, requested)
		}
		return requested, nil
	}
	return authTeamID, nil
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
