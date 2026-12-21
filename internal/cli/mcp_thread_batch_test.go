package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/store"
)

func TestMCPHistoryBatchKeepsChildWorkFromCLI(t *testing.T) {
	for _, source := range []string{"mcp", "connector"} {
		for _, adapter := range []string{"native", "text"} {
			t.Run(source+"/"+adapter, func(t *testing.T) {
				ctx := context.Background()
				cfg, path := userPrimaryConfig(t)
				cfg.Sync.IncludeDMs = new(false)
				text := adapter == "text"
				if text {
					cfg.Sync.IncludeDMs = nil
				}
				fixture := &mcpGateway{text: text}
				fixture.start(t, &cfg, fixture.batchResponse)
				// Request one more message than fits in a store batch.
				cfg.Slack.MCP.PageSize, cfg.Slack.MCP.SearchLimit, cfg.Slack.MCP.MaxPages = 501, 20, 1
				require.NoError(t, cfg.Save(path))
				configBefore, err := os.ReadFile(path)
				require.NoError(t, err)
				st, err := store.Open(cfg.DBPath)
				require.NoError(t, err)
				now := time.Unix(1700000000, 0).UTC()
				mcpReconcileCatalog(t, st, now)
				if text {
					// Text history has no ThreadTS. An arriving root can instead
					// make a previously archived orphan child eligible evidence.
					require.NoError(t, st.UpsertMessage(ctx, store.Message{WorkspaceID: "TLOCAL", ChannelID: "C123", TS: mcpWorkChild, ThreadTS: mcpWorkRoot, Text: "archivedchild", NormalizedText: "archivedchild", SourceName: "mcp", SourceRank: 4, RawJSON: "{}", UpdatedAt: now}, nil))
				}
				_, err = st.DB().ExecContext(ctx, "insert into sync_state(source_name,entity_type,entity_id,value,updated_at) values(?,?,?,?,?)", "mcp", "workspace", "TLOCAL", "2020-01-01T00:00:00Z", "2020-01-01T00:00:00Z")
				require.NoError(t, err)
				workspaceBefore := mcpWorkWorkspace(t, st)
				childBefore := apiKeyRows(t, st, "select * from messages where ts='"+mcpWorkChild+"'")
				failedTS := "1710000501.000000"
				if text {
					failedTS = "1710000502.000000"
				}
				_, err = st.DB().ExecContext(ctx, "create trigger fail_later_history_batch before insert on messages when new.ts='"+failedTS+"' begin select raise(abort,'synthetic_later_batch_failure'); end")
				require.NoError(t, err)
				require.NoError(t, st.Close())
				args := []string{"--config", path, "--json", "sync", "--source", source, "--workspace", "TLOCAL", "--channels", "C123", "--with-media=false"}
				observations := make([]mcpWorkObservation, 0, 2)
				snapshots := make([]map[string][]map[string]any, 0, 2)
				for attempt := range 2 {
					fixture.mu.Lock()
					fixture.noTool, fixture.calls = attempt == 1, nil
					fixture.mu.Unlock()
					observations = append(observations, fixture.runSync(t, args, cfg.DBPath))
					snapshots = append(snapshots, shareArchiveSnapshot(t, cfg.DBPath))
				}
				first, retry := observations[0], observations[1]

				require.Contains(t, first.Error, "synthetic_later_batch_failure")
				require.Len(t, first.Pending, 1, "committed child evidence must survive a later batch failure")
				require.Equal(t, retainedCLIKey("TLOCAL", "C123", mcpWorkRoot), first.Pending[0]["entity_id"])
				require.NotEmpty(t, first.Pending[0]["value"])
				require.Equal(t, mcpWorkToolError, retry.Error)
				require.Equal(t, first.Pending, retry.Pending, "a missing tool cannot renew or retire queued work")
				for table, before := range snapshots[0] {
					if table != "sync_state" {
						require.Equal(t, before, snapshots[1][table], table)
					}
				}
				revisions := []string{}
				for attempt, snapshot := range snapshots {
					var other []map[string]any
					historyCount := 0
					for _, row := range snapshot["sync_state"] {
						if row["entity_type"] != store.MCPHistoryEntityType {
							other = append(other, row)
							continue
						}
						historyCount++
						provider := "reference"
						if text {
							provider = "codex"
						}
						key, err := json.Marshal([]string{"TLOCAL", "C123", provider, ""})
						require.NoError(t, err)
						value, ok := row["value"].(string)
						require.True(t, ok)
						var state store.MCPHistoryState
						require.NoError(t, json.Unmarshal([]byte(value), &state))
						require.NotEmpty(t, state.Revision)
						revisions = append(revisions, state.Revision)
						expected := store.MCPHistoryState{Complete: attempt == 1, Revision: state.Revision}
						if attempt == 0 {
							expected.Pending = new("")
						}
						require.Equal(t, expected, state)
						updated, ok := row["updated_at"].(string)
						require.True(t, ok)
						_, err = time.Parse(time.RFC3339Nano, updated)
						require.NoError(t, err)
						require.Equal(t, map[string]any{"source_name": "mcp", "entity_type": store.MCPHistoryEntityType, "entity_id": string(key), "value": value, "updated_at": updated}, row)
					}
					require.Equal(t, 1, historyCount)
					require.ElementsMatch(t, append(append([]map[string]any{}, first.Pending...), workspaceBefore...), other)
				}
				require.NotEqual(t, revisions[0], revisions[1])
				wantRows := 500
				if text {
					wantRows++
				}
				for _, observed := range observations {

					require.False(t, observed.Completion)
					require.Equal(t, workspaceBefore, observed.Workspace)
					require.Len(t, observed.Rows, wantRows)
					require.Len(t, observed.FTS, wantRows)
					for _, table := range []string{"messages", "message_events", "message_event_heads", "message_fts"} {
						require.Equal(t, wantRows, observed.Counts[table], table)
					}
					wantCalls := []mcpCoverageCall{{"slack_list_channels", map[string]any{"limit": float64(20)}}, {"slack_get_channel_history", map[string]any{"channel_id": "C123", "limit": float64(501)}}}
					if text {
						wantCalls = []mcpCoverageCall{{"slack_read_channel", map[string]any{"channel_id": "C123", "limit": float64(501), "response_format": "detailed"}}}
					}
					require.Equal(t, wantCalls, observed.Calls)
					for _, row := range observed.Rows {
						require.NotEqual(t, failedTS, row["ts"])
						require.Equal(t, "mcp", row["source_name"])
						require.Equal(t, int64(4), row["source_rank"])
						require.Equal(t, int64(0), row["reply_count"])
					}
				}
				st, err = store.OpenReadOnly(cfg.DBPath)
				require.NoError(t, err)
				defer func() { require.NoError(t, st.Close()) }()
				require.Equal(t, []map[string]any{{"thread_ts": mcpWorkRoot}}, apiKeyRows(t, st, "select thread_ts from messages where ts='"+mcpWorkChild+"'"))
				require.Equal(t, retry.FTS, apiKeyRows(t, st, "select channel_id || '|' || ts as message_key from messages order by message_key"))
				if text {
					require.Equal(t, childBefore, apiKeyRows(t, st, "select * from messages where ts='"+mcpWorkChild+"'"))
				}
				configAfter, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, configBefore, configAfter)
			})
		}
	}
}

func (f *mcpGateway) batchResponse(w http.ResponseWriter, r *http.Request, call mcpCoverageCall) map[string]any {
	f.mu.Lock()
	retry := f.noTool
	f.mu.Unlock()
	payload := map[string]any{"ok": true}
	switch call.Name {
	case "slack_list_channels":
		payload["channels"] = []map[string]any{{"id": "C123", "name": "fixture", "is_channel": true}}
	case "slack_get_channel_history", "slack_read_channel":
		if call.Args["limit"] != float64(501) || call.Args["channel_id"] != "C123" {
			f.reject(w, "history request must explicitly ask for the 501-message page")
			return nil
		}
		messages := []map[string]any{}
		if !retry {
			messages = append(messages, mcpWorkMessage(mcpWorkRoot, "", false))
			if !f.text {
				messages = append(messages, mcpWorkMessage(mcpWorkChild, mcpWorkRoot, false))
			}
			for i := 3; len(messages) < 501; i++ {
				message := mcpWorkMessage(fmt.Sprintf("%d.000000", 1710000000+i), "", false)
				message["text"] = fmt.Sprintf("batchmessage%d", i)
				messages = append(messages, message)
			}
		}
		payload["messages"] = messages
		if f.text {
			payload = map[string]any{"messages": mcpWorkTextHistory(messages)}
		}
	default:
		f.reject(w, "unexpected tool call")
		return nil
	}
	return payload
}
