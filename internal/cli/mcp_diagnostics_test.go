package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/openclaw/slacrawl/internal/store"
	"github.com/stretchr/testify/require"
)

func TestMCPWorkspaceCollisionDiagnosticsAcrossCLIPaths(t *testing.T) {
	const foreignWorkspace = "TCANARYFOREIGN"
	const foreignChannel = "CCANARYFOREIGN"
	const foreignUser = "UCANARYFOREIGN"
	const canary = "synthetic-private-collision-content"
	for _, source := range []string{"mcp", "connector"} {
		for _, collision := range []string{"user", "channel", "message"} {
			t.Run(source+"/"+collision, func(t *testing.T) {
				cfg, configPath := userPrimaryConfig(t)
				ctx := context.Background()
				st, err := store.Open(cfg.DBPath)
				require.NoError(t, err)
				now := time.Now().UTC()
				for _, workspace := range []string{"TREQUEST", foreignWorkspace} {
					require.NoError(t, st.UpsertWorkspace(ctx, store.Workspace{ID: workspace, Name: "preserved", RawJSON: "{}", UpdatedAt: now}))
				}
				for _, channel := range []store.Channel{
					{ID: "CLOCAL", WorkspaceID: "TREQUEST", Kind: "public_channel", Name: "preserved", RawJSON: "{}", UpdatedAt: now},
					{ID: foreignChannel, WorkspaceID: foreignWorkspace, Kind: "public_channel", Name: "preserved", RawJSON: "{}", UpdatedAt: now},
				} {
					require.NoError(t, st.UpsertChannel(ctx, channel))
				}
				require.NoError(t, st.UpsertUser(ctx, store.User{ID: foreignUser, WorkspaceID: foreignWorkspace, Name: "preserved", RawJSON: "{}", UpdatedAt: now}))
				require.NoError(t, st.UpsertMessage(ctx, store.Message{
					WorkspaceID: foreignWorkspace, ChannelID: foreignChannel, TS: "1710000000.000001", UserID: foreignUser,
					Text: "preserved", NormalizedText: "preserved", SourceName: "api-user", SourceRank: 1, RawJSON: "{}", UpdatedAt: now,
				}, nil))
				require.NoError(t, st.SetSyncState(ctx, "mcp", "workspace", "TREQUEST", "previous-proof"))
				before := map[string][]map[string]any{}
				for _, table := range []string{"workspaces", "channels", "users", "messages", "message_files", "message_events", "message_event_heads", "message_mentions", "message_fts", "embedding_jobs", "sync_state"} {
					before[table], err = st.QueryReadOnly(ctx, "select * from "+table)
					require.NoError(t, err)
				}
				require.NoError(t, st.Close())

				f := &mcpGateway{text: true, noTool: true}
				f.start(t, &cfg, func(w http.ResponseWriter, r *http.Request, call mcpCoverageCall) map[string]any {
					channelID := "CLOCAL"
					if collision == "channel" {
						channelID = foreignChannel
					}
					payload := map[string]any{}
					switch call.Name {
					case "slack_search_channels":
						payload["results"] = "### Result 1\nChannel ID: " + channelID + "\nName: test\nIs Private: false"
					case "slack_search_users":
						if collision == "user" {
							payload["results"] = "### Result 1\nUser ID: " + foreignUser + "\nName: test"
						}
					case "slack_read_channel":
						payload["messages"] = "Channel: test (" + channelID + ")"
						if collision == "message" {

							payload["messages"] = "Channel: test (" + foreignChannel + ")\n\n=== Message from test (" + foreignUser + ") at 2024-03-09T16:00:00Z === \nMessage TS: 1710000000.000002\n" + canary + "\n\n=== Message from test (" + foreignUser + ") at 2024-03-09T16:00:00Z === \nMessage TS: 1710000000.000001\n" + canary
						}
					default:
						t.Errorf("unexpected tool %q", call.Name)
					}
					return payload
				})
				require.NoError(t, cfg.Save(configPath))
				var stdout, stderr bytes.Buffer
				app := &App{Stdout: &stdout, Stderr: &stderr}
				err = app.Run(ctx, []string{"--config", configPath, "sync", "--source", source, "--workspace", "TREQUEST", "--full"})
				if collision == "message" {
					require.ErrorContains(t, err, "does not match requested conversation")
				} else {
					require.ErrorContains(t, err, "workspace identity conflict")
				}
				output := fmt.Sprint(err) + stdout.String() + stderr.String()
				for _, value := range []string{foreignWorkspace, foreignChannel, foreignUser, "TREQUEST", canary} {
					require.NotContains(t, output, value)
				}
				st, err = store.OpenReadOnly(cfg.DBPath)
				require.NoError(t, err)
				defer func() { require.NoError(t, st.Close()) }()
				for table, prior := range before {
					rows, err := st.QueryReadOnly(ctx, "select * from "+table)
					require.NoError(t, err)
					if table == "sync_state" && collision == "message" {
						require.Len(t, rows, len(prior)+1)
						var retained []map[string]any
						for _, row := range rows {
							if row["entity_type"] != store.MCPHistoryEntityType {
								retained = append(retained, row)
								continue
							}
							value, ok := row["value"].(string)
							require.True(t, ok)
							var progress store.MCPHistoryState
							require.NoError(t, json.Unmarshal([]byte(value), &progress))
							require.NotEmpty(t, progress.Revision)
							require.Equal(t, store.MCPHistoryState{Pending: new(""), Revision: progress.Revision}, progress)
							updated, ok := row["updated_at"].(string)
							require.True(t, ok)
							_, parseErr := time.Parse(time.RFC3339Nano, updated)
							require.NoError(t, parseErr)
							require.Equal(t, map[string]any{"source_name": "mcp", "entity_type": store.MCPHistoryEntityType, "entity_id": `["TREQUEST","CLOCAL","codex",""]`, "value": value, "updated_at": updated}, row)
						}
						rows = retained
					}
					require.ElementsMatch(t, prior, rows, table)
				}
			})
		}
	}
}
