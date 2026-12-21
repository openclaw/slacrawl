package slackmcp

import (
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
)

type ChannelRecord struct {
	native     *referenceChannel // Typed admission facts and the original native object.
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Kind       string            `json:"kind"`
	Topic      string            `json:"topic"`
	Purpose    string            `json:"purpose"`
	Permalink  string            `json:"permalink"`
	IsPrivate  bool              `json:"is_private"`
	IsArchived bool              `json:"is_archived"`
}

type UserRecord struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	RealName  string `json:"real_name"`
	Title     string `json:"title"`
	Email     string `json:"email"`
	Timezone  string `json:"timezone"`
	Permalink string `json:"permalink"`
	IsBot     bool   `json:"is_bot"`
}

type MessageRecord struct {
	ChannelID     string   `json:"channel_id"`
	ChannelName   string   `json:"channel_name"`
	TS            string   `json:"ts"`
	ThreadTS      string   `json:"thread_ts"`
	AuthorID      string   `json:"author_id"`
	AuthorName    string   `json:"author_name"`
	OccurredAt    string   `json:"occurred_at"`
	Text          string   `json:"text"`
	ReplyCount    int      `json:"reply_count"`
	LatestReply   string   `json:"latest_reply"`
	Reactions     []string `json:"reactions,omitempty"`
	FileSummaries []string `json:"file_summaries,omitempty"`
}

var (
	identityRE          = regexp.MustCompile(`^(?P<name>.+?) \((?:ID: )?(?:<@)?(?P<id>[A-Z0-9]+)(?:\|[^>]+)?(?:>)?\)\s*$`)
	linkRE              = regexp.MustCompile(`\((https?://[^)]+)\)`)
	cursorRE            = regexp.MustCompile("`([^`]+)`")
	readChannelHeaderRE = regexp.MustCompile(`^Channel: #?(?P<name>.+?) \((?P<id>[A-Z0-9]+)\)$`)
	threadFooterRE      = regexp.MustCompile(`^(?P<count>\d+) replies \(latest: (?P<latest>.+?)\)$`)
)

func parseChannels(raw string) (page[ChannelRecord], error) {
	var envelope searchEnvelope
	if err := json.Unmarshal([]byte(raw), &envelope); err != nil {
		return page[ChannelRecord]{}, errors.New("decode Slack MCP channel search payload: invalid response")
	}
	var channels []ChannelRecord
	for _, block := range resultBlocks(envelope.Results) {
		fields := parseFields(block)
		id := firstNonEmpty(fields["Channel ID"], fields["ID"], permalinkChannelID(fields["Permalink"]))
		if id == "" {
			return page[ChannelRecord]{}, errors.New("Slack MCP channel result missing ID")
		}
		kind, private := channelKind(fields)
		channels = append(channels, ChannelRecord{
			ID:         id,
			Name:       strings.TrimPrefix(fields["Name"], "#"),
			Kind:       kind,
			Topic:      fields["Topic"],
			Purpose:    fields["Purpose"],
			Permalink:  parseMarkdownLink(fields["Permalink"]),
			IsPrivate:  private,
			IsArchived: strings.EqualFold(fields["Is Archived"], "true"),
		})
	}
	return page[ChannelRecord]{Items: channels, NextCursor: extractCursor(envelope.PaginationInfo)}, nil
}

func parseUsers(raw string) (page[UserRecord], error) {
	var envelope searchEnvelope
	if err := json.Unmarshal([]byte(raw), &envelope); err != nil {
		return page[UserRecord]{}, errors.New("decode Slack MCP user search payload: invalid response")
	}
	var users []UserRecord
	for _, block := range resultBlocks(envelope.Results) {
		fields := parseFields(block)
		id := firstNonEmpty(fields["User ID"], fields["ID"])
		if id == "" {
			return page[UserRecord]{}, errors.New("Slack MCP user result missing ID")
		}
		users = append(users, UserRecord{
			ID:        id,
			Name:      firstNonEmpty(fields["Username"], fields["Name"]),
			RealName:  firstNonEmpty(fields["Real Name"], fields["Name"]),
			Title:     fields["Title"],
			Email:     fields["Email"],
			Timezone:  fields["Timezone"],
			Permalink: parseMarkdownLink(fields["Permalink"]),
		})
	}
	return page[UserRecord]{Items: users, NextCursor: extractCursor(envelope.PaginationInfo)}, nil
}

func parseChannelMessages(raw string) (channelPage, error) {
	var envelope messagesEnvelope
	if err := json.Unmarshal([]byte(raw), &envelope); err != nil {
		return channelPage{}, errors.New("decode Slack MCP channel payload: invalid response")
	}
	header, _, _ := strings.Cut(envelope.Messages, "\n")
	matches := readChannelHeaderRE.FindStringSubmatch(header)
	if matches == nil {
		return channelPage{}, errors.New("parse Slack MCP channel header: invalid response")
	}
	result := channelPage{
		ChannelID:   matches[2],
		ChannelName: matches[1],
		NextCursor:  extractCursor(envelope.PaginationInfo),
	}
	_, body, ok := strings.Cut(envelope.Messages, "=== Message from ")
	if !ok {
		return result, nil
	}
	for _, block := range strings.Split(body, "\n\n=== Message from ") {
		header, remainder, ok := strings.Cut(block, " === \nMessage TS: ")
		if !ok {
			continue
		}
		ts, messageBody, ok := strings.Cut(remainder, "\n")
		if !ok {
			continue
		}
		identity, occurredAt, ok := strings.Cut(header, " at ")
		if !ok {
			return channelPage{}, errors.New("parse Slack MCP message time: invalid response")
		}
		message := parseMessageBody(identity, occurredAt, strings.TrimSpace(ts), messageBody)
		message.ChannelID = result.ChannelID
		message.ChannelName = result.ChannelName
		result.Messages = append(result.Messages, message)
	}
	return result, nil
}

func parseThreadMessages(raw, channelID string) (threadPage, error) {
	var envelope messagesEnvelope
	if err := json.Unmarshal([]byte(raw), &envelope); err != nil {
		return threadPage{}, errors.New("decode Slack MCP thread payload: invalid response")
	}
	parentPart, repliesPart, ok := strings.Cut(envelope.Messages, "\n\n=== THREAD REPLIES")
	parent, err := parseThreadMessage(parentPart, channelID, "")
	if err != nil {
		if !ok {
			return threadPage{}, errors.New("Slack MCP thread payload missing replies separator")
		}
		return threadPage{}, err
	}
	var replies []MessageRecord
	repliesBody := repliesPart
	if _, rest, ok := strings.Cut(repliesPart, "\n\n"); ok {
		repliesBody = rest
	}
	repliesBody = strings.TrimPrefix(repliesBody, "--- Reply ")
	for _, block := range strings.Split(repliesBody, "\n\n--- Reply ") {
		_, body, ok := strings.Cut(block, " ---\n")
		if !ok {
			continue
		}
		reply, err := parseThreadMessage(body, channelID, parent.TS)
		if err != nil {
			return threadPage{}, err
		}
		replies = append(replies, reply)
	}
	return threadPage{Parent: &parent, Replies: replies, NextCursor: extractCursor(envelope.PaginationInfo)}, nil
}

func parseThreadMessage(raw, channelID, threadTS string) (MessageRecord, error) {
	lines := strings.Split(raw, "\n")
	from := fieldValue(lines, "From: ")
	occurredAt := fieldValue(lines, "Time: ")
	ts := fieldValue(lines, "Message TS: ")
	if occurredAt == "" || ts == "" {
		return MessageRecord{}, errors.New("Slack MCP thread message missing required fields")
	}
	message := parseMessageBody(from, occurredAt, ts, collectAfterMessageTS(lines))
	message.ChannelID = channelID
	message.ThreadTS = threadTS
	return message, nil
}

func channelKind(fields map[string]string) (string, bool) {
	kind := strings.ToLower(firstNonEmpty(fields["Type"], fields["Channel Type"]))
	private := strings.EqualFold(fields["Is Private"], "true") || strings.Contains(kind, "private")
	if private {
		return "private_channel", true
	}
	if strings.Contains(kind, "public") || strings.EqualFold(fields["Is Private"], "false") {
		return "public_channel", false
	}
	return "mcp_channel", false
}

func parseFields(block string) map[string]string {
	fields := map[string]string{}
	currentKey := ""
	for _, line := range strings.Split(block, "\n") {
		trimmed := strings.TrimRight(line, " \t")
		if trimmed == "---" {
			continue
		}
		if key, value, ok := splitField(trimmed); ok {
			currentKey = key
			fields[key] = value
			continue
		}
		if strings.TrimSpace(trimmed) != "" && currentKey != "" {
			if fields[currentKey] != "" {
				fields[currentKey] += "\n"
			}
			fields[currentKey] += trimmed
		}
	}
	return fields
}

func splitField(line string) (string, string, bool) {
	key, value, ok := strings.Cut(line, ":")
	if !ok {
		return "", "", false
	}
	for _, ch := range key {
		if (ch < 'A' || ch > 'Z') && (ch < 'a' || ch > 'z') && (ch < '0' || ch > '9') && ch != ' ' && ch != '_' {
			return "", "", false
		}
	}
	return key, strings.TrimSpace(value), true
}

func resultBlocks(results string) []string {
	parts := strings.Split(results, "### Result ")
	blocks := make([]string, 0, len(parts)-1)
	for _, part := range parts[1:] {
		if _, body, ok := strings.Cut(part, "\n"); ok {
			blocks = append(blocks, body)
		}
	}
	return blocks
}

func parseNameID(value string) (string, string) {
	matches := identityRE.FindStringSubmatch(strings.TrimSpace(value))
	if matches == nil {
		return strings.TrimSpace(value), ""
	}
	return matches[1], matches[2]
}

func parseMarkdownLink(value string) string {
	matches := linkRE.FindStringSubmatch(value)
	if matches == nil {
		return ""
	}
	return matches[1]
}

func permalinkChannelID(value string) string {
	link := parseMarkdownLink(value)
	_, rest, _ := strings.Cut(link, "/archives/")
	id, _, _ := strings.Cut(rest, "/")
	return id
}

func extractCursor(value string) string {
	matches := cursorRE.FindStringSubmatch(value)
	if matches == nil {
		return ""
	}
	return matches[1]
}

func parseMessageBody(from, occurredAt, ts, body string) MessageRecord {
	name, id := parseNameID(from)
	message := MessageRecord{TS: ts, AuthorID: id, AuthorName: firstNonEmpty(name, from), OccurredAt: occurredAt}
	lines := strings.Split(body, "\n")
footers:
	for len(lines) > 0 {
		last := strings.TrimSpace(lines[len(lines)-1])
		switch {
		case last == "":
		case strings.HasPrefix(last, "Files: "):
			message.FileSummaries = splitMetadataList(strings.TrimPrefix(last, "Files: "))
		case strings.HasPrefix(last, "Reactions: "):
			message.Reactions = splitMetadataList(strings.TrimPrefix(last, "Reactions: "))
		case strings.HasPrefix(last, "Thread: "):
			matches := threadFooterRE.FindStringSubmatch(strings.TrimPrefix(last, "Thread: "))
			if matches == nil {
				break footers
			}
			message.ReplyCount, _ = strconv.Atoi(matches[1])
			message.LatestReply = matches[2]
		default:
			break footers
		}
		lines = lines[:len(lines)-1]
	}
	message.Text = strings.TrimSpace(strings.Join(lines, "\n"))
	return message
}

func splitMetadataList(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, part)
		}
	}
	return result
}

func collectAfterMessageTS(lines []string) string {
	var result []string
	capture := false
	for _, line := range lines {
		if strings.HasPrefix(line, "Message TS: ") {
			capture = true
			continue
		}
		if capture {
			result = append(result, line)
		}
	}
	return strings.Join(result, "\n")
}

func fieldValue(lines []string, prefix string) string {
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix)
		}
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
