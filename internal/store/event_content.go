package store

import (
	"encoding/json"
	"encoding/json/jsontext"
	"net/url"
	"slices"
	"strings"
)

func slackEventSource(source string) bool {
	return source == "api-bot" || source == "api-user" || source == "desktop-indexeddb"
}

// A comparison key, not an event ID. IDs must distinguish A -> B -> A on
// share merge. Leave both archived payloads and the latest message intact.
func eventContent(source, payload string) string {
	return normalizedEventContent(source, payload, true)
}

func normalizedEventContent(source, payload string, ignoreBlockIDs bool) string {
	if !slackEventSource(source) {
		return payload
	}
	// Never collapse duplicate object keys, invalid Unicode or large numbers.
	if !jsontext.Value(payload).IsValid() {
		return payload
	}
	var message map[string]any
	decoder := json.NewDecoder(strings.NewReader(payload))
	decoder.UseNumber()
	if decoder.Decode(&message) != nil || message == nil {
		return payload
	}
	if ignoreBlockIDs {
		stripBlockIDs(message, false)
	}
	for _, key := range []string{"last_read", "unread_count", "subscribed"} {
		delete(message, key)
	}
	sortEventSet(message, "reply_users")
	reactions, _ := message["reactions"].([]any)
	for _, value := range reactions {
		reaction, _ := value.(map[string]any)
		sortEventSet(reaction, "users")
	}
	if len(reactions) == 0 && reactions != nil {
		delete(message, "reactions")
	} else {
		sortEventSet(message, "reactions")
	}
	for _, key := range []string{"files", "attachments"} {
		items, _ := message[key].([]any)
		for _, item := range items {
			fields, _ := item.(map[string]any)
			for name, field := range fields {
				if name == "url_private" || name == "url_private_download" || name == "image_url" || strings.HasPrefix(name, "thumb_") {
					if raw, ok := field.(string); ok {
						fields[name] = eventFileURL(raw)
					}
				}
			}
		}
	}
	normalized, err := json.Marshal(message)
	if err != nil {
		return payload
	}
	return string(normalized)
}

// Slack assigns fresh IDs to anonymous blocks on each response. Do not
// discard identifiers in application metadata or change the archived JSON.
func stripBlockIDs(value any, inBlock bool) {
	switch item := value.(type) {
	case []any:
		for _, child := range item {
			stripBlockIDs(child, inBlock)
		}
	case map[string]any:
		if inBlock {
			if _, ok := item["block_id"].(string); ok {
				delete(item, "block_id")
			}
		}
		for key, child := range item {
			switch key {
			case "blocks", "attachments":
				stripBlockIDs(child, true)
			case "message", "previous_message", "root":
				stripBlockIDs(child, false)
			case "metadata", "event_payload":
				continue
			default:
				if inBlock {
					stripBlockIDs(child, true)
				}
			}
		}
	}
}

func sortEventSet(fields map[string]any, key string) {
	values, _ := fields[key].([]any)
	if len(values) < 2 {
		return
	}
	encoded := make([]json.RawMessage, len(values))
	for i, value := range values {
		data, err := json.Marshal(value)
		if err != nil {
			return
		}
		encoded[i] = data
	}
	slices.SortFunc(encoded, func(a, b json.RawMessage) int { return slices.Compare(a, b) })
	fields[key] = encoded
}

// Keep the path, file version, and arbitrary query parameters. Only Slack
// file delivery signatures and their associated expiry fields can rotate.
func eventFileURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host != "files.slack.com" || u.User != nil {
		return raw
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return raw
	}
	switch {
	case q.Get("Signature") != "":
		q.Del("Signature")
		q.Del("Expires")
		q.Del("Key-Pair-Id")
	case q.Get("X-Amz-Signature") != "":
		q.Del("X-Amz-Signature")
		q.Del("X-Amz-Date")
		q.Del("X-Amz-Expires")
		q.Del("X-Amz-Credential")
		q.Del("X-Amz-Security-Token")
	default:
		return raw
	}
	u.RawQuery = q.Encode()
	return u.String()
}
