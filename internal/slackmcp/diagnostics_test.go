package slackmcp

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/openclaw/slacrawl/internal/store"
	"github.com/stretchr/testify/require"
)

const diagnosticCanary = "SYNTHETIC_PRIVATE_MCP_CONTENT"
const diagnosticNumber = "867530912345678901234567890"

func TestParserDiagnosticsExcludeResponseContent(t *testing.T) {
	channels := func(raw string) error { _, err := parseChannels(raw); return err }
	users := func(raw string) error { _, err := parseUsers(raw); return err }
	messages := func(raw string) error { _, err := parseChannelMessages(raw); return err }
	thread := func(raw string) error { _, err := parseThreadMessages(raw, "C123"); return err }
	reference := func(raw string) error { return decodeReferenceResponse(raw, &referenceResponse{}) }
	for _, tc := range []struct {
		name, raw, want string
		parse           func(string) error
	}{
		{"channel JSON", `{"results":` + diagnosticNumber + `}`, "channel search payload: invalid response", channels},
		{"user JSON", `{"results":` + diagnosticNumber + `}`, "user search payload: invalid response", users},
		{"message JSON", `{"messages":` + diagnosticNumber + `}`, "channel payload: invalid response", messages},
		{"thread JSON", `{"messages":` + diagnosticNumber + `}`, "thread payload: invalid response", thread},
		{"channel ID", `{"results":"### Result 1\nName: ` + diagnosticCanary + `"}`, "channel result missing ID", channels},
		{"user ID", `{"results":"### Result 1\nName: ` + diagnosticCanary + `"}`, "user result missing ID", users},
		{"channel header", `{"messages":"` + diagnosticCanary + `"}`, "channel header: invalid response", messages},
		{"message header", `{"messages":"Channel: test (C123)\n\n=== Message from ` + diagnosticCanary + ` === \nMessage TS: 1.000001\nbody"}`, "message time: invalid response", messages},
		{"thread header", `{"messages":"` + diagnosticCanary + `"}`, "missing replies separator", thread},
		{"reference JSON", `{"channels":[{"id":` + diagnosticNumber + `}]}`, "invalid Slack API response", reference},
		{"reference error", `{"ok":false,"error":"` + diagnosticCanary + `"}`, "Slack API reported an error", reference},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.parse(tc.raw)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, fmt.Sprintf("%+v", err), diagnosticCanary)
			require.NotContains(t, err.Error(), diagnosticNumber)
		})
	}
}

func TestPaginationDiagnosticsExcludeCursor(t *testing.T) {
	calls := 0
	err := walkPages(3, func(cursor string) (string, error) {
		if calls > 0 {
			require.Equal(t, diagnosticCanary, cursor)
		}
		calls++
		return diagnosticCanary, nil
	})
	require.EqualError(t, err, "MCP pagination repeated cursor")
	require.Equal(t, 2, calls)
}

func TestPersistenceDiagnosticsPreserveUnrelatedErrors(t *testing.T) {
	for _, err := range []error{context.Canceled, context.DeadlineExceeded, errors.New("database unavailable")} {
		require.True(t, err == persistenceError(err))
	}
	collision := fmt.Errorf("write batch: %w", &store.WorkspaceCollisionError{Entity: "message", ID: diagnosticCanary})
	err := persistenceError(collision)
	require.ErrorContains(t, err, "workspace identity conflict")
	require.NotContains(t, err.Error(), diagnosticCanary)
}

func TestSyncDiagnosticsExcludeReturnedConversationIdentity(t *testing.T) {
	for _, failThread := range []bool{false, true} {
		t.Run(fmt.Sprintf("thread=%v", failThread), func(t *testing.T) {
			server := admissionGateway(t, true, func(name string, _ map[string]any) map[string]any {
				switch name {
				case "slack_list_channels":
					return map[string]any{"ok": true, "channels": []map[string]any{{"id": diagnosticCanary, "name": "test"}}}
				case "slack_get_users":
					return map[string]any{"ok": true, "members": []any{}}
				case "slack_get_channel_history":
					if failThread {
						return map[string]any{"ok": true, "messages": []map[string]any{{"ts": diagnosticNumber, "text": "root", "reply_count": 1}}}
					}
				case "slack_get_thread_replies":
				default:
					t.Errorf("unexpected tool %q", name)
				}
				return map[string]any{"error": diagnosticCanary}
			})
			defer server.Close()
			st := admissionStore(t)
			_, err := Sync(t.Context(), st, Options{WorkspaceID: "T123", Config: admissionConfig(t, server), Full: true})
			if failThread {
				require.ErrorContains(t, err, "read MCP thread:")
			} else {
				require.ErrorContains(t, err, "read MCP channel:")
			}
			require.NotContains(t, fmt.Sprintf("%+v", err), diagnosticCanary)
			require.NotContains(t, err.Error(), diagnosticNumber)
			state, err := st.GetSyncState(context.Background(), SourceName, "workspace", "T123")
			require.ErrorIs(t, err, sql.ErrNoRows)
			require.Empty(t, state)
		})
	}
}
