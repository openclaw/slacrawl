package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/openclaw/slacrawl/internal/config"
)

type mcpCoverageCall struct {
	Name string         `json:"name"`
	Args map[string]any `json:"arguments"`
}

type mcpGateway struct {
	t       *testing.T
	text    bool
	mu      sync.Mutex
	noTool  bool
	attempt int
	calls   []mcpCoverageCall
}

func (g *mcpGateway) start(t *testing.T, cfg *config.Config, respond func(http.ResponseWriter, *http.Request, mcpCoverageCall) map[string]any) {
	t.Helper()
	g.t = t
	const token = "synthetic-cli-token"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			g.reject(w, "unexpected credential")
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params mcpCoverageCall `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			g.reject(w, "invalid request JSON")
			return
		}
		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": "2025-03-26"}
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
			return
		case "tools/list":
			names := []string{"slack_list_channels", "slack_get_users", "slack_get_channel_history", "slack_get_thread_replies"}
			if g.text {
				names = []string{"slack_search_channels", "slack_search_users", "slack_read_channel", "slack_read_thread"}
			}
			g.mu.Lock()
			if g.noTool {
				names = names[:3]
			}
			g.mu.Unlock()
			var tools []map[string]string
			for _, name := range names {
				tools = append(tools, map[string]string{"name": name})
			}
			result = map[string]any{"tools": tools}
		case "tools/call":
			g.mu.Lock()
			g.calls = append(g.calls, req.Params)
			g.mu.Unlock()
			payload := respond(w, r, req.Params)
			if payload == nil {
				return // The fixture wrote an HTTP failure.
			}
			raw, err := json.Marshal(payload)
			if err != nil {
				g.reject(w, "invalid fixture response")
				return
			}
			result = map[string]any{"content": []map[string]any{{"type": "text", "text": string(raw)}}}
		default:
			g.reject(w, "unexpected method "+req.Method)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			t.Errorf("write fixture response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	cfg.Slack.Bot.Enabled, cfg.Slack.User.Enabled, cfg.Slack.App.Enabled = false, false, false
	mcp := &cfg.Slack.MCP
	mcp.Enabled, mcp.Transport, mcp.BaseURL = true, "http", server.URL
	mcp.ConnectorID = ""
	mcp.TokenEnv, mcp.AccountIDEnv = "SLACRAWL_CLI_MCP_TOKEN", "SLACRAWL_CLI_MCP_ACCOUNT"
	t.Setenv(mcp.TokenEnv, token)
	t.Setenv(mcp.AccountIDEnv, "")
}

func (g *mcpGateway) reject(w http.ResponseWriter, reason string) {
	g.t.Errorf("MCP fixture: %s", reason)
	http.Error(w, "fixture request rejected", http.StatusBadRequest)
}

func (g *mcpGateway) observed() []mcpCoverageCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.calls)
}

func (g *mcpGateway) begin(attempt int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.attempt, g.calls = attempt, nil
}
