package mcpclient

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

type rpcCall func(context.Context, string, any, any) error

type clientIdentity struct {
	protocolVersion, name, version string
}

func (id clientIdentity) initialize(ctx context.Context, call rpcCall, notify func(context.Context, string, any) error) error {
	var result struct {
		ProtocolVersion string `json:"protocolVersion"`
	}
	if err := call(ctx, "initialize", map[string]any{
		"protocolVersion": cmp.Or(id.protocolVersion, DefaultProtocolVersion),
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    cmp.Or(id.name, "slacrawl"),
			"version": cmp.Or(id.version, "dev"),
		},
	}, &result); err != nil {
		return err
	}
	if strings.TrimSpace(result.ProtocolVersion) == "" {
		return errors.New("MCP initialize response missing protocolVersion")
	}
	return notify(ctx, "notifications/initialized", map[string]any{})
}

type rpcEnvelope struct {
	ID     json.RawMessage  `json:"id"`
	Result *json.RawMessage `json:"result"`
	Error  *struct {
		Code int64 `json:"code"`
	} `json:"error"`
}

func (r rpcEnvelope) decode(method string, out any) error {
	if r.Error != nil {
		return fmt.Errorf("MCP %s JSON-RPC error %d", method, r.Error.Code)
	}
	if r.Result == nil {
		return fmt.Errorf("MCP %s response missing result", method)
	}
	if out != nil {
		if err := json.Unmarshal(*r.Result, out); err != nil {
			return fmt.Errorf("decode MCP %s result: invalid response", method)
		}
	}
	return nil
}

func listTools(ctx context.Context, call rpcCall) ([]Tool, error) {
	var tools []Tool
	cursor := ""
	seen := map[string]bool{}
	for {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var page toolsPage
		if err := call(ctx, "tools/list", params, &page); err != nil {
			return nil, err
		}
		tools = append(tools, page.Tools...)
		if strings.TrimSpace(page.NextCursor) == "" {
			return tools, nil
		}
		if seen[page.NextCursor] {
			return nil, errors.New("MCP tools/list repeated cursor")
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
}

func callToolText(ctx context.Context, call rpcCall, name string, arguments map[string]any) (string, error) {
	var result toolCallResult
	if err := call(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": stripEmptyArguments(arguments),
	}, &result); err != nil {
		return "", err
	}
	if result.IsError {
		return "", errors.New("MCP tools/call reported an error")
	}
	parts := make([]string, 0, len(result.Content))
	for _, item := range result.Content {
		if item.Type != "" && item.Type != "text" {
			continue
		}
		if strings.TrimSpace(item.Text) != "" {
			parts = append(parts, item.Text)
		}
	}
	text := strings.Join(parts, "\n")
	if strings.TrimSpace(text) == "" {
		return "", errors.New("MCP tools/call returned no text content")
	}
	return text, nil
}
