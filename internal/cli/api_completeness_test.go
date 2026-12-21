package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
)

func TestAPIHistoryCompletenessFromCLI(t *testing.T) {
	const priorLatest = "1709900000.000000"
	const attemptedOldest = "1709896400.000000"
	const parentTS = "1710000001.000000"
	const historyError = "conversations.history returned has_more without a continuation cursor; scan remains incomplete; slacrawl does not support timestamp pagination"
	const repliesError = "conversations.replies returned has_more without a continuation cursor; scan remains incomplete; slacrawl does not support timestamp pagination"
	const limitedError = "Slack reported a history/message limit; completeness of the requested interval is uncertified; review workspace history availability"
	for _, tc := range []struct {
		name, wantError string
	}{
		{"history-more", historyError},
		{"history-more-empty", historyError},
		{"replies-more", repliesError},
		{"replies-more-empty", repliesError},
		{"history-limited", limitedError},
		{"history-limited-earlier", limitedError},
		{"history-limited-bounded", limitedError},
		{"complete", ""},
		{"history-cursor-false", ""},
		{"history-cursor-absent", ""},
		{"replies-cursor-false", ""},
		{"replies-cursor-absent", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg, configPath := userPrimaryConfig(t)
			cfg.Slack.App.Enabled = false
			cfg.Sync.IncludeDMs = new(false)
			t.Setenv(cfg.Slack.Bot.TokenEnv, "fixture-bot")
			t.Setenv(cfg.Slack.User.TokenEnv, "fixture-user")
			require.NoError(t, cfg.Save(configPath))
			loaded, err := config.Load(configPath)
			require.NoError(t, err)
			require.Equal(t, new(false), loaded.Sync.IncludeDMs)
			scope := ""
			if tc.name == "history-limited-bounded" {
				scope = attemptedOldest
			}
			key := retainedCLIKey("T123", "C123", scope)
			st, err := store.Open(cfg.DBPath)
			require.NoError(t, err)
			now := time.Unix(1710000000, 0).UTC()
			require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "C123", WorkspaceID: "T123", Name: "fixture", Kind: "public_channel", RawJSON: "{}", UpdatedAt: now}))
			require.NoError(t, st.SetSyncState(ctx, "api-bot", "history_coverage_v1", key, fmt.Sprintf("{\"complete\":true,\"latest\":%q}", priorLatest)))
			require.NoError(t, st.SetSyncState(ctx, "api-bot", "workspace", "T123", "2020-01-01T00:00:00Z"))
			parent := slack.Message{Msg: slack.Msg{Channel: "C123", Type: "message", Timestamp: parentTS, Text: "history-parent", ReplyCount: 2}, SubMessage: &slack.Msg{Channel: "C123"}}
			// Matching the history projection makes the seeded parent a stable
			// event; its valid replies echo still changes source and rank.
			require.NoError(t, st.UpsertMessage(ctx, store.Message{ChannelID: "C123", WorkspaceID: "T123", TS: parentTS, Text: parent.Text, NormalizedText: parent.Text, ReplyCount: 2, SourceName: "api-bot", SourceRank: 2, RawJSON: store.MarshalRaw(parent), UpdatedAt: now}, nil))
			beforeWorkspace := apiKeyRows(t, st, "select * from sync_state where source_name='api-bot' and entity_type='workspace'")
			require.NoError(t, st.Close())

			var corrected atomic.Bool
			server, calls := apiPageServer(t, false, func(call apiKeyCall, payload map[string]any) {
				kind := "history"
				var first, last []any
				if call.Path == "/conversations.history" {
					first = []any{apiKeyMessage("1710000000.000000", "completeness-h1"), parent}
					last = []any{apiKeyMessage("1710000003.000000", "completeness-h2")}
					limited := tc.name == "history-limited" || tc.name == "history-limited-bounded"
					if call.Cursor == "" {
						limited = tc.name == "history-limited-earlier"
					}
					payload["is_limited"] = limited && !corrected.Load()
				} else {
					kind = "replies"
					if call.TS != parentTS {
						t.Errorf("unexpected thread %q", call.TS)
						return
					}
					echo := parent
					echo.ThreadTimestamp = parentTS
					r1 := apiKeyMessage("1710000002.000000", "completeness-r1")
					r2 := apiKeyMessage("1710000004.000000", "completeness-r2")
					r1["thread_ts"], r2["thread_ts"] = parentTS, parentTS
					first, last = []any{echo, r1}, []any{r2}
				}
				if tc.name == kind+"-more-empty" {
					last = []any{}
				}
				if tc.name == kind+"-cursor-absent" {
					last, first = append(first, last...), []any{}
				}
				if call.Cursor == "" {
					payload["messages"] = first
					payload["response_metadata"] = map[string]any{"next_cursor": kind + "-next"}
					if tc.name != kind+"-cursor-absent" {
						payload["has_more"] = tc.name != kind+"-cursor-false"
					}
				} else {
					if call.Cursor != kind+"-next" {
						t.Errorf("unexpected %s cursor %q", kind, call.Cursor)
						return
					}
					payload["messages"] = last
					payload["has_more"] = strings.HasPrefix(tc.name, kind+"-more") && !corrected.Load()
				}
			})
			var stdout, stderr bytes.Buffer
			app := &App{Stdout: &stdout, Stderr: &stderr, apiURL: server.URL + "/", httpClient: server.Client()}
			args := []string{"--config", configPath, "--json", "sync", "--source", "api", "--with-media=false"}
			if scope != "" {
				args = append(args, "--since", scope)
			}
			runErr := app.Run(ctx, args)
			st, err = store.OpenReadOnly(cfg.DBPath)
			require.NoError(t, err)
			defer func() { require.NoError(t, st.Close()) }()
			coverage := apiCompletenessCoverage(t, st, key)
			workspacePreserved := reflect.DeepEqual(beforeWorkspace, apiKeyRows(t, st, "select * from sync_state where source_name='api-bot' and entity_type='workspace'"))
			var result map[string]any
			if stdout.Len() > 0 {
				require.NoError(t, json.Unmarshal(stdout.Bytes(), &result))
			}
			observedCalls := calls()
			require.NotEmpty(t, observedCalls)
			if tc.wantError != "" {
				require.EqualError(t, runErr, tc.wantError)
				require.True(t, workspacePreserved)
				require.True(t, coverage.Complete)
				require.Equal(t, priorLatest, coverage.Latest)
				require.NotNil(t, coverage.Pending)
				require.Equal(t, attemptedOldest, *coverage.Pending)
				require.Empty(t, result, "incomplete CLI must not print success")
				require.Contains(t, stderr.String(), "state=failed")
				require.NotContains(t, stderr.String(), "state=finished")
			} else {
				require.NoError(t, runErr)
				require.False(t, workspacePreserved)
				require.Contains(t, result, "status")
				require.Nil(t, coverage.Pending)
				require.True(t, coverage.Complete)
			}
			allTS := []string{"1710000000.000000", parentTS, "1710000002.000000", "1710000003.000000", "1710000004.000000"}
			wantTS := slices.Clone(allTS)
			if tc.name == "history-more-empty" || strings.HasPrefix(tc.name, "replies-more") {
				wantTS = append(wantTS[:3], wantTS[4:]...)
			}
			if tc.name == "replies-more-empty" {
				wantTS = wantTS[:3]
			}
			apiCompletenessAssertRows(t, st, wantTS)
			wantCalls := apiCompletenessCalls(observedCalls[0].Latest, attemptedOldest, tc.name == "history-cursor-absent")
			if strings.HasPrefix(tc.name, "replies-more") {
				wantCalls = wantCalls[:3]
			}
			require.Equal(t, wantCalls, observedCalls)
			if tc.wantError == "" {
				require.Equal(t, observedCalls[0].Latest, coverage.Latest)
				return
			}

			require.NoError(t, st.Close())
			corrected.Store(true)
			stdout.Reset()
			stderr.Reset()
			require.NoError(t, app.Run(ctx, args))
			st, err = store.OpenReadOnly(cfg.DBPath)
			require.NoError(t, err)
			coverage = apiCompletenessCoverage(t, st, key)
			retryCalls := calls()[len(observedCalls):]
			require.NotEmpty(t, retryCalls)
			require.Equal(t, apiCompletenessCalls(retryCalls[0].Latest, attemptedOldest, false), retryCalls)
			require.True(t, coverage.Complete)
			require.Nil(t, coverage.Pending)
			require.Equal(t, retryCalls[0].Latest, coverage.Latest)
			require.NotEqual(t, priorLatest, coverage.Latest)
			require.NotEqual(t, beforeWorkspace, apiKeyRows(t, st, "select * from sync_state where source_name='api-bot' and entity_type='workspace'"))
			wantTS = allTS
			if tc.name == "history-more-empty" {
				wantTS = append(wantTS[:3], wantTS[4:]...)
			}
			if tc.name == "replies-more-empty" {
				wantTS = wantTS[:4]
			}
			apiCompletenessAssertRows(t, st, wantTS)
			require.NoError(t, json.Unmarshal(stdout.Bytes(), &result))
			require.Contains(t, result, "status")
		})
	}
}

func apiCompletenessCoverage(t *testing.T, st *store.Store, key string) apiKeyCoverage {
	t.Helper()
	raw, err := st.GetSyncState(context.Background(), "api-bot", "history_coverage_v1", key)
	require.NoError(t, err)
	var coverage apiKeyCoverage
	require.NoError(t, json.Unmarshal([]byte(raw), &coverage))
	return coverage
}

func apiCompletenessCounts(t *testing.T, st *store.Store) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, table := range []string{"messages", "message_events", "message_event_heads", "message_files", "message_mentions", "message_fts"} {
		counts[table] = len(apiKeyRows(t, st, "select * from "+table))
	}
	return counts
}

func apiCompletenessAssertRows(t *testing.T, st *store.Store, timestamps []string) {
	t.Helper()
	rows := apiKeyRows(t, st, "select ts,source_name,source_rank from messages order by ts")
	var actual []string
	for _, row := range rows {
		ts := row["ts"].(string)
		actual = append(actual, ts)
		if ts == "1710000000.000000" || ts == "1710000003.000000" {
			require.Equal(t, "api-bot", row["source_name"])
			require.EqualValues(t, 2, row["source_rank"])
		} else {
			require.Equal(t, "api-user", row["source_name"])
			require.EqualValues(t, 1, row["source_rank"])
		}
	}
	require.Equal(t, timestamps, actual)
	require.Equal(t, map[string]int{"messages": len(timestamps), "message_events": len(timestamps) + 1, "message_event_heads": len(timestamps) + 1, "message_files": len(timestamps) - 1, "message_mentions": len(timestamps) - 1, "message_fts": len(timestamps)}, apiCompletenessCounts(t, st))
	require.Len(t, apiKeyDerived(t, st), len(timestamps)-1)
	parent := apiKeyRows(t, st, "select raw_json from messages where ts='1710000001.000000'")
	require.Len(t, parent, 1)
	var message slack.Message
	require.NoError(t, json.Unmarshal([]byte(parent[0]["raw_json"].(string)), &message))
	require.Equal(t, "1710000001.000000", message.ThreadTimestamp)
	require.NotNil(t, message.SubMessage)
	require.Empty(t, message.SubMessage.Timestamp)
}

func apiCompletenessCalls(horizon, oldest string, historyEmptyFirst bool) []apiKeyCall {
	first := apiKeyCall{Path: "/conversations.history", Oldest: oldest, Latest: horizon}
	last := first
	last.Cursor = "history-next"
	replies := []apiKeyCall{
		{Path: "/conversations.replies", TS: "1710000001.000000"},
		{Path: "/conversations.replies", Cursor: "replies-next", TS: "1710000001.000000"},
	}
	if historyEmptyFirst {
		return append([]apiKeyCall{first, last}, replies...)
	}
	return append(append([]apiKeyCall{first}, replies...), last)
}
