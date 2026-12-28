package cli

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
	"github.com/stretchr/testify/require"
)

func TestMCPNativeCoverageAcrossCLIPaths(t *testing.T) {
	const cursorCanary = "SYNTHETIC_MCP_COVERAGE_CURSOR"

	for _, source := range []string{"mcp", "connector"} {
		for _, policy := range []struct {
			name  string
			value *bool
		}{{"omitted", nil}, {"false", new(false)}, {"true", new(true)}} {
			for _, mode := range []string{"complete", "history-has-more", "replies-cursor"} {
				t.Run(source+"/"+policy.name+"/"+mode, func(t *testing.T) {

					cfg, path := userPrimaryConfig(t)
					cfg.Sync.IncludeDMs = policy.value
					f := &mcpGateway{}
					f.start(t, &cfg, func(w http.ResponseWriter, r *http.Request, call mcpCoverageCall) map[string]any {
						payload := map[string]any{"ok": true}
						switch call.Name {
						case "slack_list_channels":
							payload["channels"] = []map[string]any{{"id": "CFIRST", "name": "first", "is_channel": true}, {"id": "CSECOND", "name": "second", "is_channel": true}}
						case "slack_get_users":
							payload["members"] = []map[string]any{{"id": "UONE", "name": "fixture"}}
						case "slack_get_channel_history", "slack_get_thread_replies":
							channel, _ := call.Args["channel_id"].(string)
							thread, _ := call.Args["thread_ts"].(string)
							messages := mcpCoverageMessages(channel, thread)
							if messages == nil {
								f.reject(w, "unexpected conversation or thread")
								return nil
							}
							payload["messages"] = messages
							if mode == "history-has-more" && channel == "CFIRST" && thread == "" {
								payload["has_more"] = true
							}
							if mode == "replies-cursor" && thread == "1710000000.000001" {
								payload["response_metadata"] = map[string]any{"next_cursor": cursorCanary}
							}
						default:
							f.reject(w, "unexpected tool")
							return nil
						}
						return payload
					})
					require.NoError(t, cfg.Save(path))
					loaded, err := config.Load(path)
					require.NoError(t, err)
					require.Equal(t, policy.value, loaded.Sync.IncludeDMs)
					ctx := context.Background()
					st, err := store.Open(cfg.DBPath)
					require.NoError(t, err)
					require.NoError(t, st.EnsureWorkspace(ctx, store.Workspace{ID: "TLOCAL", Name: "fixture", RawJSON: "{}", UpdatedAt: time.Unix(1, 0).UTC()}))
					// Seed both timestamps directly: SetSyncState stamps updated_at now.
					_, err = st.DB().ExecContext(ctx, "insert into sync_state(source_name,entity_type,entity_id,value,updated_at) values(?,?,?,?,?)", "mcp", "workspace", "TLOCAL", "2020-01-01T00:00:00Z", "2020-01-01T00:00:00Z")
					require.NoError(t, err)
					before, err := st.QueryReadOnly(ctx, "select * from sync_state where source_name='mcp' and entity_type='workspace' and entity_id='TLOCAL'")
					require.NoError(t, err)
					require.NoError(t, st.Close())
					var stdout, stderr bytes.Buffer
					app := &App{Stdout: &stdout, Stderr: &stderr}
					runErr := app.Run(ctx, []string{"--config", path, "--no-color", "sync", "--source", source, "--workspace", "TLOCAL", "--full", "--with-media=false"})
					st, err = store.OpenReadOnly(cfg.DBPath)
					require.NoError(t, err)
					defer func() { require.NoError(t, st.Close()) }()
					after, err := st.QueryReadOnly(ctx, "select * from sync_state where source_name='mcp' and entity_type='workspace' and entity_id='TLOCAL'")
					require.NoError(t, err)
					rows, err := st.QueryReadOnly(ctx, "select channel_id || '|' || ts || '|' || text || '|' || source_name || '|' || source_rank as record from messages order by channel_id,ts")
					require.NoError(t, err)
					records := make([]string, 0, len(rows))
					for _, row := range rows {
						records = append(records, fmt.Sprint(row["record"]))
					}
					output := stdout.String() + stderr.String() + fmt.Sprint(runErr)
					counts := map[string]int{}
					cursorLeaked := strings.Contains(output, cursorCanary)
					for _, table := range []string{"workspaces", "channels", "users", "messages", "message_files", "message_events", "message_event_heads", "message_mentions", "message_fts", "embedding_jobs", "sync_state"} {
						rows, err := st.QueryReadOnly(ctx, "select * from "+table)
						require.NoError(t, err, table)
						counts[table] = len(rows)
						cursorLeaked = cursorLeaked || strings.Contains(fmt.Sprint(rows), cursorCanary)
					}
					ftsCounts := []int{}
					for _, token := range []string{"coveragealpha", "coveragebeta", "coveragegamma", "coveragedelta", "coverageepsilon"} {
						rows, err := st.QueryReadOnly(ctx, "select message_key from message_fts where message_fts match '"+token+"'")
						require.NoError(t, err)
						ftsCounts = append(ftsCounts, len(rows))
					}
					observedCalls := slices.DeleteFunc(f.observed(), func(c mcpCoverageCall) bool {
						return c.Name == "slack_get_users" || c.Name == "slack_list_channels"
					})
					completed := strings.Contains(output, "Completed")
					require.Equal(t, []string{"CFIRST|1710000000.000001|coveragealpha|mcp|4", "CFIRST|1710000001.000002|coveragebeta|mcp|4", "CFIRST|1710000010.000003|coveragegamma|mcp|4", "CFIRST|1710000011.000004|coveragedelta|mcp|4", "CSECOND|1710000020.000005|coverageepsilon|mcp|4"}, records)
					require.Equal(t, 5, counts["message_events"])
					require.Equal(t, 5, counts["message_event_heads"])
					require.Equal(t, 5, counts["message_fts"])
					require.Equal(t, []int{1, 1, 1, 1, 1}, ftsCounts)
					require.False(t, cursorLeaked)
					require.Equal(t, []mcpCoverageCall{
						{"slack_get_channel_history", map[string]any{"channel_id": "CFIRST", "limit": float64(100)}},
						{"slack_get_thread_replies", map[string]any{"channel_id": "CFIRST", "thread_ts": "1710000000.000001"}},
						{"slack_get_thread_replies", map[string]any{"channel_id": "CFIRST", "thread_ts": "1710000010.000003"}},
						{"slack_get_channel_history", map[string]any{"channel_id": "CSECOND", "limit": float64(100)}},
					}, observedCalls)
					if mode == "complete" {
						require.NoError(t, runErr)
						require.NotEqual(t, before, after)
						require.True(t, completed)
					} else {
						require.EqualError(t, runErr, mcpWorkMoreError)
						require.Equal(t, before, after)
						require.False(t, completed)
					}
				})
			}
		}
	}
}

func mcpCoverageMessages(channel, thread string) []map[string]any {
	message := func(ts, text string) map[string]any {
		return map[string]any{"channel": channel, "context_team_id": "TLOCAL", "ts": ts, "user": "UONE", "text": text}
	}
	if channel == "CSECOND" && thread == "" {
		return []map[string]any{message("1710000020.000005", "coverageepsilon")}
	}
	if channel != "CFIRST" {
		return nil
	}
	root1, root2 := message("1710000000.000001", "coveragealpha"), message("1710000010.000003", "coveragegamma")
	root1["reply_count"], root1["latest_reply"] = 1, "1710000001.000002"
	root2["reply_count"], root2["latest_reply"] = 1, "1710000011.000004"
	// History and replies use identical parent projections, avoiding an extra
	// legitimate parent event when the thread response refreshes metadata.
	switch thread {
	case "":
		return []map[string]any{root1, root2}
	case "1710000000.000001":
		reply := message("1710000001.000002", "coveragebeta")
		reply["thread_ts"] = thread
		return []map[string]any{root1, reply}
	case "1710000010.000003":
		reply := message("1710000011.000004", "coveragedelta")
		reply["thread_ts"] = thread
		return []map[string]any{root2, reply}
	}
	return nil
}
