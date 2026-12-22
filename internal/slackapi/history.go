package slackapi

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/openclaw/crawlkit/progress"
	"github.com/slack-go/slack"

	"github.com/openclaw/slacrawl/internal/search"
	"github.com/openclaw/slacrawl/internal/store"
)

func (c *Client) syncChannelMessagesWithSource(ctx context.Context, st *store.Store, workspaceID string, channel slack.Channel, opts store.APIHistoryOptions, now time.Time, replies threadSyncSource, source channelSyncSource) error {
	if source.token == "" {
		return errors.New("history token is required")
	}
	attempt, err := st.BeginAPIHistory(ctx, store.APIHistoryScope{
		SourceName: source.sourceName, WorkspaceID: workspaceID, ChannelID: channel.ID, Since: source.coverageScope,
	}, opts, slackTimestamp(now))
	if err != nil {
		return err
	}
	checkAttempt := func() error { return st.CheckAPIHistory(ctx, attempt) }
	historyIncomplete := false
	replyRequired := false
	replySkipped := false
	syncedThreads := map[string]struct{}{}
	pendingThreads := map[string]store.ThreadWork{}
	completedThreads := map[string]struct{}{}
	var discovery *store.ThreadWorkDiscovery
	if source.retainedThreads {
		discovery = &store.ThreadWorkDiscovery{SourceName: SourceUser, WorkspaceID: workspaceID, ChannelID: channel.ID, ExcludedTS: completedThreads}
		work, err := st.PrepareThreadWork(ctx, SourceUser, workspaceID, channel.ID, &attempt)
		if err != nil {
			return err
		}
		for _, item := range work {
			pendingThreads[item.TS] = item
		}
	}
	syncThreadOnce := func(threadTS string) error {
		if err := checkAttempt(); err != nil {
			return err
		}
		if _, ok := syncedThreads[threadTS]; ok {
			return nil
		}
		var work *store.ThreadWork
		if pending, ok := pendingThreads[threadTS]; ok {
			work = &pending
		}
		// Page hints may belong to another sync's job. Leave them unattempted
		// until this invocation admits work, which can happen on a later page.
		if source.retainedThreads && work == nil {
			return nil
		}
		threadKey := workspaceID + "|" + channel.ID + "|" + threadTS
		saveSkip := func(reason string) (bool, error) {
			result, err := st.ApplyWriteBatch(ctx, store.WriteBatch{
				HistoryGuard: &attempt,
				ThreadGuard:  work,
				SyncStates:   []store.SyncStateWrite{{SourceName: SourceUser, EntityType: "thread_skip", EntityID: threadKey, Value: reason}},
			})
			if !result.ThreadWorkRevoked && err == nil {
				replySkipped = true
			}
			return !result.ThreadWorkRevoked, err
		}
		if reason, ok := source.threadSkip.SkipReason(channel.ID, threadSkipScope(channel)); ok {
			saved, err := saveSkip(reason)
			if saved && err == nil {
				syncedThreads[threadTS] = struct{}{}
			}
			return err
		}
		outcome, err := c.syncThread(ctx, st, workspaceID, channel.ID, threadTS, attempt.EnforceRetention, now, replies, work, source.threadSkip, &attempt)
		if outcome == threadSyncIncomplete {
			historyIncomplete = true
		}
		if outcome == threadSyncUnattempted {
			return err
		}
		syncedThreads[threadTS] = struct{}{}
		if err != nil {
			reason := channelSkipReason(err)
			if work != nil && reason == "thread_not_found" {
				// An unavailable retained root does not imply a channel-wide access failure.
				source.threadSkip.RecordOmission()
				_, saveErr := saveSkip("thread_not_found")
				return saveErr
			}
			if reason == "missing_scope" || reason == "not_in_channel" || reason == "channel_not_found" {
				saved, saveErr := saveSkip(reason)
				if saveErr != nil {
					return saveErr
				}
				if saved {
					source.threadSkip.Record(channel.ID, threadSkipScope(channel), reason)
				}
				return nil
			}
			return err
		}
		if outcome == threadSyncRevoked || outcome == threadSyncIncomplete {
			return nil
		}
		if work != nil {
			completed, err := st.CompleteThreadWork(ctx, *work, threadKey, &attempt)
			if completed {
				completedThreads[threadTS] = struct{}{}
			}
			return err
		}
		_, err = st.ApplyWriteBatch(ctx, store.WriteBatch{HistoryGuard: &attempt, SyncStateDeletes: []store.SyncStateDelete{{SourceName: SourceUser, EntityType: "thread_skip", EntityID: threadKey}}})
		if err == nil {
			completedThreads[threadTS] = struct{}{}
		}
		return err
	}

	saveChannelState := func(entityType, value string) error {
		_, err := st.ApplyWriteBatch(ctx, store.WriteBatch{HistoryGuard: &attempt, SyncStates: []store.SyncStateWrite{
			{SourceName: source.sourceName, EntityType: entityType, EntityID: channel.ID, Value: value},
		}})
		return err
	}
	cursor := ""
	seen := map[string]bool{}
	joined := false
	historyLimited := false
	for {
		resp, err := c.getConversationHistory(ctx, source.token, &slack.GetConversationHistoryParameters{
			ChannelID: channel.ID,
			Cursor:    cursor,
			Limit:     200,
			Oldest:    attempt.Oldest,
			Latest:    attempt.Latest,
			Inclusive: attempt.Inclusive,
		}, checkAttempt)
		if err != nil {
			reason := channelSkipReason(err)
			if source.skipMissingScope && reason == "missing_scope" {
				source.threadSkip.RecordOmission()
				return saveChannelState("channel_skip", "missing_scope")
			}
			if source.allowJoin && !joined && reason == "not_in_channel" && !channel.IsPrivate {
				joinErr := c.joinConversation(ctx, channel.ID, checkAttempt)
				if err := checkAttempt(); err != nil {
					return err
				}
				if c.run != nil && rateLimitExceeded(joinErr) {
					return joinErr
				}
				if joinErr == nil {
					joined = true
					if setErr := saveChannelState("channel_join", "joined"); setErr != nil {
						return setErr
					}
					continue
				}
				if setErr := saveChannelState("channel_join", "failed:"+joinErr.Error()); setErr != nil {
					return setErr
				}
			}
			if reason == "not_in_channel" || reason == "channel_not_found" {
				source.threadSkip.RecordOmission()
				return saveChannelState("channel_skip", reason)
			}
			return fmt.Errorf("channel %s history: %w", channel.ID, err)
		}
		historyLimited = historyLimited || resp.IsLimited
		messages, err := pageWrites(resp.Messages, workspaceID, channel.ID, source.sourceName, source.sourceRank, now, attempt.EnforceRetention)
		if err != nil {
			return fmt.Errorf("channel %s history: %w", channel.ID, err)
		}
		batch := store.WriteBatch{HistoryGuard: &attempt, Messages: messages, ThreadDiscovery: discovery}
		var threadTSs []string
		queued := make(map[string]bool)
		for i := range messages {
			parent := &messages[i].Message
			if parent.ReplyCount <= 0 {
				continue
			}
			replyRequired = true
			if source.retainedThreads {
				batch.PendingThreads = append(batch.PendingThreads, store.ThreadWork{SourceName: SourceUser, WorkspaceID: workspaceID, ChannelID: channel.ID, TS: parent.TS})
			}
			if _, synced := syncedThreads[parent.TS]; replies.token != "" && !synced && !queued[parent.TS] {
				queued[parent.TS] = true
				threadTSs = append(threadTSs, parent.TS)
			}
		}
		result, err := st.ApplyWriteBatch(ctx, batch)
		if err != nil {
			return err
		}
		historyIncomplete = historyIncomplete || len(result.CollisionsSkipped) > 0
		collidedTSs := map[string]bool{}
		for _, skip := range result.CollisionsSkipped {
			source.threadSkip.RecordOmission()
			c.skipMessageCollision(skip.Err, workspaceID, skip.ChannelID, skip.TS)
			collidedTSs[skip.TS] = true
		}
		for _, work := range result.PendingThreads {
			pendingThreads[work.TS] = work
		}
		for _, threadTS := range threadTSs {
			// A collided parent belongs to another workspace; its thread does too.
			if collidedTSs[threadTS] {
				continue
			}
			if err := syncThreadOnce(threadTS); err != nil {
				return err
			}
		}
		if err := checkPageCursor("conversations.history", seen, resp.NextCursor, resp.HasMore); err != nil {
			return err
		}
		if resp.NextCursor == "" {
			break
		}
		cursor = resp.NextCursor
	}
	// A later accessible page cannot certify an earlier limited response.
	// Keep the old completed horizon and pending interval for a retry.
	if historyLimited {
		return &incompleteScanError{errors.New("Slack reported a history/message limit; completeness of the requested interval is uncertified; review workspace history availability")}
	}
	if source.retainedThreads {
		roots, err := st.ChannelThreadRoots(ctx, workspaceID, channel.ID)
		if err != nil {
			return err
		}
		batch := store.WriteBatch{HistoryGuard: &attempt, ThreadDiscovery: discovery}
		for _, root := range roots {
			batch.PendingThreads = append(batch.PendingThreads, store.ThreadWork{SourceName: SourceUser, WorkspaceID: workspaceID, ChannelID: channel.ID, TS: root.TS})
		}
		if len(batch.PendingThreads) > 0 {
			result, err := st.ApplyWriteBatch(ctx, batch)
			if err != nil {
				return err
			}
			for _, work := range result.PendingThreads {
				pendingThreads[work.TS] = work
			}
		}
		if replies.token != "" {
			for _, ts := range slices.Sorted(maps.Keys(pendingThreads)) {
				if err := syncThreadOnce(ts); err != nil {
					return err
				}
			}
		}
	}
	if replyRequired || len(pendingThreads) > 0 {
		if replies.blocked != nil {
			return replies.blocked
		}
		if attempt.Resuming && (replies.token == "" || replySkipped) {
			return &incompleteScanError{errors.New("cannot complete pending history without fetching required replies")}
		}
	}
	// Repair shares the ordinary history key but cannot drain Sync's
	// retained reply work, even if the new page lost its reply hint.
	if c.run == nil && attempt.Resuming && attempt.Since == "" && !source.retainedThreads {
		work, err := st.PendingThreadWork(ctx, SourceUser, workspaceID, channel.ID)
		if err != nil {
			return err
		}
		for _, root := range work {
			if _, fetched := completedThreads[root.TS]; !fetched {
				return st.CheckAPIHistory(ctx, attempt)
			}
		}
	}
	// Keep the exact attempted interval and its prior completed horizon when
	// any page omitted a collision, without vetoing another channel's progress.
	if historyIncomplete {
		return st.CheckAPIHistory(ctx, attempt)
	}
	if err := st.CompleteAPIHistory(ctx, attempt); err != nil {
		return err
	}
	if c.run != nil {
		c.run.completed.Add(1)
	}
	return nil
}

type threadSyncResult uint8

const (
	threadSyncComplete threadSyncResult = iota
	threadSyncRevoked
	threadSyncUnattempted
	threadSyncIncomplete
)

func (c *Client) syncThread(ctx context.Context, st *store.Store, workspaceID string, channelID string, threadTS string, enforceRetention bool, now time.Time, source threadSyncSource, work *store.ThreadWork, skips *threadSkipTracker, history *store.APIHistoryAttempt) (threadSyncResult, error) {
	cursor := ""
	seen := map[string]bool{}
	// Rejection before the first request must leave a later page free to
	// process newly admitted work; revocation after a request still counts.
	revokedResult := threadSyncUnattempted
	outcome := threadSyncComplete
	revokedOutcome := func(fallback threadSyncResult) threadSyncResult {
		if outcome == threadSyncIncomplete {
			return outcome
		}
		return fallback
	}
	checkAttempt := func() error {
		if history != nil {
			return st.CheckAPIHistory(ctx, *history)
		}
		return ctx.Err()
	}
	for {
		if err := checkAttempt(); err != nil {
			return revokedOutcome(revokedResult), err
		}
		if work != nil {
			current, err := st.ThreadWorkCurrent(ctx, *work)
			if err != nil {
				return revokedOutcome(revokedResult), err
			}
			if !current {
				return revokedOutcome(revokedResult), nil
			}
		}
		revokedResult = threadSyncRevoked
		resp, err := c.getConversationReplies(ctx, source.token, &slack.GetConversationRepliesParameters{
			ChannelID: channelID,
			Timestamp: threadTS,
			Cursor:    cursor,
			Limit:     200,
		}, checkAttempt)
		if err := checkAttempt(); err != nil {
			return revokedOutcome(revokedResult), err
		}
		if work != nil {
			current, checkErr := st.ThreadWorkCurrent(ctx, *work)
			if checkErr != nil {
				return outcome, checkErr
			}
			if !current {
				return revokedOutcome(threadSyncRevoked), nil
			}
		}
		if err != nil {
			return outcome, err
		}
		messages, err := pageWrites(resp.Messages, workspaceID, channelID, source.sourceName, source.sourceRank, now, enforceRetention)
		if err != nil {
			return outcome, fmt.Errorf("channel %s replies: %w", channelID, err)
		}
		batch := store.WriteBatch{HistoryGuard: history, Messages: messages, ThreadGuard: work}
		if work == nil {
			batch.PendingThreadOnCollision = &store.ThreadWork{SourceName: SourceUser, WorkspaceID: workspaceID, ChannelID: channelID, TS: threadTS}
		}
		// Empty guarded pages also establish whether this generation still owns
		// the response before cursor traversal or completion.
		if len(batch.Messages) > 0 || work != nil || history != nil {
			result, err := st.ApplyWriteBatch(ctx, batch)
			if err != nil {
				return outcome, err
			}
			if result.ThreadWorkRevoked {
				return revokedOutcome(threadSyncRevoked), nil
			}
			if len(result.CollisionsSkipped) > 0 {
				outcome = threadSyncIncomplete
			}
			for _, skip := range result.CollisionsSkipped {
				skips.RecordOmission()
				c.skipMessageCollision(skip.Err, workspaceID, skip.ChannelID, skip.TS)
			}
		}
		if err := checkPageCursor("conversations.replies", seen, resp.NextCursor, resp.HasMore); err != nil {
			return outcome, err
		}
		if resp.NextCursor == "" {
			return outcome, nil
		}
		cursor = resp.NextCursor
	}
}

// A channel-local pagination failure leaves its checkpoint pending. It must
// not starve healthy channels when the pending scan runs first next time.
type incompleteScanError struct{ error }

func channelLocalFailure(err error) bool {
	var incomplete *incompleteScanError
	if errors.As(err, &incomplete) || errors.Is(err, store.ErrAPIHistoryUnqualified) || errors.Is(err, store.ErrInvalidAPIHistory) {
		return true
	}
	var diagnostic *nativeDiagnosticError
	if errors.As(err, &diagnostic) && (diagnostic.phase == "response decode" || diagnostic.phase == "message decode") {
		return true
	}
	// Only known conversation-local Slack errors can be deferred. Auth,
	// transport, ownership and persistence failures still stop the batch.
	switch channelSkipReason(err) {
	case "thread_not_found", "is_archived", "channel_not_found", "not_in_channel", "invalid_cursor", "missing_scope":
		return true
	}
	return false
}

func checkPageCursor(method string, seen map[string]bool, next string, more bool) error {
	if next == "" {
		if more {
			return &incompleteScanError{fmt.Errorf("%s returned has_more without a continuation cursor; scan remains incomplete; slacrawl does not support timestamp pagination", method)}
		}
		return nil
	}
	if seen[next] {
		return &incompleteScanError{fmt.Errorf("%s repeated cursor", method)}
	}
	seen[next] = true
	return nil
}

func pageWrites(page []rawConversationMessage, workspaceID, channelID, source string, rank int, now time.Time, enforceRetention bool) ([]store.MessageWrite, error) {
	if err := validateMessagePage(page, channelID); err != nil {
		return nil, &incompleteScanError{err}
	}
	messages := make([]store.MessageWrite, len(page))
	for i, raw := range page {
		raw.Message.Channel = channelID
		messages[i] = store.MessageWrite{
			Message:                toStoreMessage(workspaceID, raw.Message, source, rank, raw.RawPayload, now),
			Mentions:               search.ExtractMentions(raw.Message.Text),
			EnforceRetention:       enforceRetention,
			SkipWorkspaceCollision: true,
		}
	}
	return messages, nil
}

type threadSyncSource struct {
	blocked    error
	token      string
	sourceName string
	sourceRank int
}

type channelSyncSource struct {
	token            string
	sourceName       string
	sourceRank       int
	allowJoin        bool
	skipMissingScope bool
	preserveMetadata bool
	threadSkip       *threadSkipTracker
	coverageScope    string
	retainedThreads  bool
}

func (c *Client) syncChannels(ctx context.Context, st *store.Store, workspaceID string, channels []slack.Channel, opts SyncOptions, now time.Time, userRepliesAvailable bool, threadSkip *threadSkipTracker) error {
	// Tail repair keeps its existing user-token reply capability.
	replies := threadSyncSource{}
	if userRepliesAvailable {
		replies = threadSyncSource{token: c.tokens.User, sourceName: SourceUser, sourceRank: 1}
	}
	source := channelSyncSource{
		token:      c.tokens.Bot,
		sourceName: SourceBot,
		sourceRank: 2,
		allowJoin:  syncAutoJoin(opts),
		threadSkip: threadSkip,
	}
	channels, historyOptions, err := c.prepareChannels(ctx, st, workspaceID, channels, opts, source, nil)
	if err != nil {
		return err
	}
	return c.syncChannelsWithSource(ctx, st, workspaceID, channels, opts, historyOptions, now, replies, source)
}

func syncAutoJoin(opts SyncOptions) bool {
	return opts.AutoJoin == nil || *opts.AutoJoin
}

func excludedChannelNames(values []string) map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	excluded := make(map[string]struct{}, len(values))
	for _, value := range values {
		name := normalizeChannelName(value)
		if name != "" {
			excluded[name] = struct{}{}
		}
	}
	return excluded
}

func channelExcluded(channel slack.Channel, excluded map[string]struct{}) bool {
	return channelExcludedByNameOrID(channel.Name, channel.ID, excluded)
}

func channelExcludedByNameOrID(name, id string, excluded map[string]struct{}) bool {
	if len(excluded) == 0 {
		return false
	}
	if _, ok := excluded[normalizeChannelName(name)]; ok {
		return true
	}
	_, ok := excluded[normalizeChannelName(id)]
	return ok
}

func normalizeChannelName(value string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(value), "#"))
}

// Slack Connect channels and Grid users can belong to several workspaces.
// Keep the first owner and skip collisions without aborting the sync.
func (c *Client) skipChannelCollision(ctx context.Context, st *store.Store, workspaceID string, channel slack.Channel, now time.Time, preserveMetadata bool) (bool, error) {
	write := st.UpsertChannel
	if preserveMetadata {
		write = st.EnsureChannel
	}
	err := write(ctx, toStoreChannel(workspaceID, channel, now))
	if store.IsWorkspaceCollision(err, "channel") {
		c.warnLogger().Warn("skipping channel owned by another workspace",
			"workspace_id", workspaceID,
			"channel_id", channel.ID,
			"channel_name", channel.Name,
			"err", err,
		)
		return true, nil
	}
	return false, err
}

func (c *Client) skipUserCollision(ctx context.Context, st *store.Store, workspaceID string, user slack.User, now time.Time) (bool, error) {
	err := st.UpsertUser(ctx, ToStoreUser(workspaceID, user, now))
	if store.IsWorkspaceCollision(err, "user") {
		c.warnLogger().Warn("skipping user owned by another workspace",
			"workspace_id", workspaceID,
			"user_id", user.ID,
			"user_name", user.Name,
			"err", err,
		)
		return true, nil
	}
	return false, err
}

func (c *Client) skipMessageCollision(err error, workspaceID, channelID, ts string) bool {
	if !store.IsWorkspaceCollision(err, "message") {
		return false
	}
	c.warnLogger().Warn("skipping message owned by another workspace",
		"workspace_id", workspaceID,
		"channel_id", channelID,
		"ts", ts,
		"err", err,
	)
	return true
}

func (c *Client) warnLogger() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

func (c *Client) prepareChannels(ctx context.Context, st *store.Store, workspaceID string, channels []slack.Channel, opts SyncOptions, source channelSyncSource, hints map[string]store.APIHistoryHint) ([]slack.Channel, store.APIHistoryOptions, error) {
	channels, err := c.admitChannels(workspaceID, channels, source.threadSkip)
	if err != nil || len(channels) == 0 {
		return nil, store.APIHistoryOptions{}, err
	}
	channels, historyOptions, err := c.channelSyncPlan(ctx, st, workspaceID, channels, opts)
	if err != nil {
		return nil, store.APIHistoryOptions{}, err
	}
	if c.run != nil {
		c.run.selected += int64(len(channels))
		// Use each channel's own last attempt, even if it never completed.
		// A busy channel must not monopolize every scheduled run.
		slices.SortStableFunc(channels, func(a, b slack.Channel) int {
			return compareHistory(hints[a.ID], hints[b.ID])
		})
	}
	return channels, historyOptions, nil
}

type channelQueue struct {
	channels []slack.Channel
	hints    map[string]store.APIHistoryHint
	run      func([]slack.Channel) error
}

func compareHistory(a, b store.APIHistoryHint) int {
	if a.Horizon != b.Horizon {
		return cmp.Compare(a.Horizon, b.Horizon)
	}
	if a.Pending == b.Pending {
		// Parallel attempts share a horizon. Their fresh random generations
		// break pending ties without pinning one channel ahead of its peers.
		return cmp.Compare(a.Generation, b.Generation)
	}
	if a.Pending {
		return -1
	}
	return 1
}

func (q *channelQueue) hint(i int) store.APIHistoryHint {
	return q.hints[q.channels[i].ID]
}

func (q *channelQueue) drain(n int) error {
	for n > 0 {
		// A pending scan can need several pages before its first reply
		// request. Give it a turn without faster workers taking that slot.
		count := 1
		if !q.hint(0).Pending {
			for count < n && !q.hint(count).Pending {
				count++
			}
		}
		batch := q.channels[:count]
		q.channels = q.channels[count:]
		n -= count
		if err := q.run(batch); err != nil {
			return err
		}
	}
	return nil
}

// Give leading unfinished work a turn before directory calls, but discover
// DMs first if an older DM may need that budget. Only the live catalog admits it.
func (q *channelQueue) beforeDiscovery(dmHints map[string]store.APIHistoryHint, allow, excluded map[string]struct{}) error {
	var oldest *store.APIHistoryHint
	for id, hint := range dmHints {
		if _, ok := allow[id]; !hint.DM || (len(allow) > 0 && !ok) || channelExcludedByNameOrID(hint.Name, id, excluded) {
			continue
		}
		if oldest == nil || compareHistory(hint, *oldest) < 0 {
			oldest = &hint
		}
	}
	i := 0
	for i < len(q.channels) {
		hint := q.hint(i)
		if (hint.Horizon != 0 && !hint.Pending) || (oldest != nil && compareHistory(*oldest, hint) < 0) {
			break
		}
		i++
	}
	return q.drain(i)
}

// Merge the two sorted catalogs by completion time. Keep equal horizons
// together so a normal refresh can still use the full worker pool.
func refreshByAge(primary, dms *channelQueue) error {
	for len(primary.channels) > 0 && len(dms.channels) > 0 {
		older, newer := primary, dms
		if compareHistory(dms.hint(0), primary.hint(0)) < 0 {
			older, newer = dms, primary
		}
		n := 1
		for n < len(older.channels) {
			order := compareHistory(older.hint(n), newer.hint(0))
			if order > 0 || (order == 0 && older == dms) {
				break
			}
			n++
		}
		if err := older.drain(n); err != nil {
			return err
		}
	}
	if err := primary.drain(len(primary.channels)); err != nil {
		return err
	}
	return dms.drain(len(dms.channels))
}

func (c *Client) syncChannelsWithSource(ctx context.Context, st *store.Store, workspaceID string, channels []slack.Channel, opts SyncOptions, historyOptions store.APIHistoryOptions, now time.Time, replies threadSyncSource, source channelSyncSource) error {
	if len(channels) == 0 {
		return nil
	}
	source.coverageScope = opts.Since
	source.retainedThreads = opts.ordinarySync && opts.Since == ""
	var err error
	tracker := progress.New(c.logger, progress.Options{
		Name:  "sync",
		Unit:  "channels",
		Total: int64(len(channels)),
		Attrs: []any{"workspace_id", workspaceID, "source", source.sourceName},
	})
	var partialMu sync.Mutex
	var partial error
	deferFailure := func(err error) {
		partialMu.Lock()
		defer partialMu.Unlock()
		if partial == nil || (rateLimitExceeded(err) && !rateLimitExceeded(partial)) {
			partial = err
		}
	}
	finish := func(err error) error {
		if partial != nil {
			if c.run.incomplete == nil || rateLimitExceeded(partial) {
				c.run.incomplete = partial
			}
			if err == nil {
				tracker.Finish(partial)
				return nil
			}
		}
		tracker.Finish(err)
		return err
	}
	historyPause := c.pauseFor(source.token, "conversations.history")
	// Check a pause inherited from another process before acquiring a new
	// generation. A blocked restart must not age an unvisited checkpoint.
	if c.run != nil {
		if _, err := historyPause.enter(ctx, c, time.Now(), false); err != nil {
			if !rateLimitExceeded(err) {
				return finish(err)
			}
			deferFailure(err)
			return finish(nil)
		}
	}
	var replyPause *methodPause
	if source.retainedThreads && replies.token != "" {
		replyPause = c.pauseFor(replies.token, "conversations.replies")
	}
	syncOne := func(ctx context.Context, channel slack.Channel) error {
		// Leave unstarted channels untouched if history itself is blocked.
		// A limited join or reply must not cancel other history workers.
		if c.run != nil {
			if failure := c.run.budget.method(historyPause).err(); failure != nil {
				deferFailure(failure)
				return nil
			}
			// Don't renew the generation of known reply work after a peer
			// has exhausted the only credential that can finish it.
			if replyPause != nil {
				if failure := c.run.budget.method(replyPause).err(); failure != nil {
					work, err := st.PendingThreadWork(ctx, SourceUser, workspaceID, channel.ID)
					if err != nil {
						return err
					}
					if len(work) > 0 {
						deferFailure(failure)
						return nil
					}
				}
			}
		}
		skip, err := c.skipChannelCollision(ctx, st, workspaceID, channel, now, source.preserveMetadata)
		if err != nil {
			return err
		}
		if skip {
			source.threadSkip.RecordOmission()
			return nil
		}
		if err := c.syncChannelMessagesWithSource(ctx, st, workspaceID, channel, historyOptions, now, replies, source); err != nil {
			if c.run != nil && (channelLocalFailure(err) || rateLimitExceeded(err)) {
				deferFailure(err)
				return nil
			}
			return err
		}
		tracker.Add(1, "channel_id", channel.ID, "channel_name", channel.Name)
		return nil
	}

	workers := min(opts.Concurrency, len(channels))
	if workers <= 1 {
		for _, channel := range channels {
			if err = syncOne(ctx, channel); err != nil {
				break
			}
		}
		return finish(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work := make(chan slack.Channel)
	var wg sync.WaitGroup
	var firstFailure sync.Once
	var workerErr error
	for range workers {
		wg.Go(func() {
			for channel := range work {
				if err := syncOne(ctx, channel); err != nil {
					firstFailure.Do(func() {
						workerErr = err
						cancel()
					})
					return
				}
			}
		})
	}
send:
	for _, channel := range channels {
		select {
		case <-ctx.Done():
			break send
		case work <- channel:
		}
	}
	close(work)
	wg.Wait()

	// Caller cancellation can arrive after the final write. Prefer the error
	// that stopped the workers over cancellation of their siblings.
	if workerErr == nil {
		workerErr = ctx.Err()
	}
	return finish(workerErr)
}

func (c *Client) channelSyncPlan(ctx context.Context, st *store.Store, workspaceID string, channels []slack.Channel, opts SyncOptions) ([]slack.Channel, store.APIHistoryOptions, error) {
	options := store.APIHistoryOptions{Full: opts.Full, RestoreRequested: !opts.enforceRetention && (opts.Since != "" || opts.Full), RequireComplete: opts.Incremental}
	if opts.Since != "" || opts.Full || !opts.LatestOnly {
		return channels, options, nil
	}
	cursors, err := st.ChannelSyncCursors(ctx, workspaceID)
	if err != nil {
		return nil, options, err
	}
	latestByChannel := make(map[string]store.ChannelSyncCursor, len(cursors))
	for _, cursor := range cursors {
		latestByChannel[cursor.ID] = cursor
	}
	selected := make([]slack.Channel, 0, len(channels))
	for _, channel := range channels {
		cursor, ok := latestByChannel[channel.ID]
		if !ok {
			seeded, err := st.ChannelRetentionSeeded(ctx, workspaceID, channel.ID)
			if err != nil {
				return nil, options, err
			}
			cursor.RetentionSeeded = seeded
		}
		if cursor.LatestTS != "" || cursor.RetentionSeeded {
			selected = append(selected, channel)
		}
	}
	return selected, options, nil
}

type threadSkipTracker struct {
	mu       sync.Mutex
	scopes   map[string]string
	channels map[string]string
	omitted  bool
}

func newThreadSkipTracker() *threadSkipTracker {
	return &threadSkipTracker{
		scopes:   make(map[string]string),
		channels: make(map[string]string),
	}
}

// Omitted work vetoes full coverage without entering the replies skip cache.
// Workers share this monotonic fact; later successful pages cannot clear it.
func (t *threadSkipTracker) RecordOmission() {
	if t != nil {
		t.mu.Lock()
		t.omitted = true
		t.mu.Unlock()
	}
}

func (t *threadSkipTracker) Omitted() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.omitted
}

func (t *threadSkipTracker) Record(channelID, scope, reason string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if reason == "missing_scope" {
		t.scopes[scope] = reason
		return
	}
	t.channels[channelID] = reason
}

func (t *threadSkipTracker) SkipReason(channelID, scope string) (string, bool) {
	if t == nil {
		return "", false
	}
	t.mu.Lock()
	scopeReason, scopeSkipped := t.scopes[scope]
	channelReason, channelSkipped := t.channels[channelID]
	t.mu.Unlock()
	if scopeSkipped {
		return scopeReason, true
	}
	return channelReason, channelSkipped
}

func (t *threadSkipTracker) Skipped() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	skipped := len(t.scopes) > 0 || len(t.channels) > 0
	t.mu.Unlock()
	return skipped
}

func threadSkipScope(channel slack.Channel) string {
	if kind := dmChannelKind(channel); kind != "" {
		return kind
	}
	if channel.IsPrivate {
		return "private_channel"
	}
	return "public_channel"
}

// Return the original code only for exact machine comparisons. Diagnostics
// must use err.Error() so arbitrary provider text cannot bypass redaction.
func channelSkipReason(err error) string {
	var slackErr slack.SlackErrorResponse
	if errors.As(err, &slackErr) && slackErr.Err != "" {
		return slackErr.Err
	}
	return ""
}

func isMissingScopeError(err error) bool {
	return channelSkipReason(err) == "missing_scope"
}

func (c *Client) probeDMAccess(ctx context.Context, workspaceID string) (string, string, error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if !c.dmPolicy.Enabled(c.tokens.User != "") || c.tokens.User == "" {
		return "", "", nil
	}
	dms, err := c.fetchDMs(ctx, workspaceID, nil)
	if ctx.Err() != nil {
		return "", "", ctx.Err()
	}
	if err != nil {
		if isMissingScopeError(err) {
			return "im:read,mpim:read", "", nil
		}
		return "", "catalog_failed", nil
	}

	var sampleIM, sampleMPIM string
	for _, dm := range dms {
		switch dmChannelKind(dm) {
		case "im":
			if sampleIM == "" {
				sampleIM = dm.ID
			}
		case "mpim":
			if sampleMPIM == "" {
				sampleMPIM = dm.ID
			}
		}
		if sampleIM != "" && sampleMPIM != "" {
			break
		}
	}

	// Probe one available conversation per kind. A later successful sample must
	// not erase a failure or missing scope from the other kind.
	var missing []string
	failure := ""
	for _, sample := range []struct{ channelID, scope string }{
		{sampleIM, "im:history"}, {sampleMPIM, "mpim:history"},
	} {
		if sample.channelID == "" {
			continue
		}
		_, historyErr := c.getConversationHistory(ctx, c.tokens.User, &slack.GetConversationHistoryParameters{
			ChannelID: sample.channelID,
			Limit:     1,
		}, nil)
		if ctx.Err() != nil {
			return strings.Join(missing, ","), failure, ctx.Err()
		}
		if isMissingScopeError(historyErr) {
			missing = append(missing, sample.scope)
		} else if historyErr != nil {
			failure = "history_failed"
		}
	}
	return strings.Join(missing, ","), failure, ctx.Err()
}

func (c *Client) userAuthAvailable(ctx context.Context, workspaceID string) (bool, error) {
	if c.tokens.User == "" {
		return false, nil
	}
	auth, err := c.authTest(ctx, c.tokens.User)
	if err != nil {
		if c.run != nil && rateLimitExceeded(err) {
			return false, err
		}
		return false, nil
	}
	// Invalid optional auth keeps bot-only coverage; valid auth from another
	// workspace must stop before its replies can be stored under this workspace.
	if _, err := authenticatedWorkspaceID(auth, workspaceID); err != nil {
		return false, fmt.Errorf("user token: %w", err)
	}
	return true, nil
}
