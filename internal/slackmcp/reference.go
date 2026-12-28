package slackmcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/store"
)

type referenceResponse struct {
	OK               bool                      `json:"ok"`
	Error            string                    `json:"error"`
	HasMore          bool                      `json:"has_more"`
	IsLimited        bool                      `json:"is_limited"`
	Channels         []referenceChannel        `json:"channels"`
	Members          []referenceUser           `json:"members"`
	Messages         []referenceMessage        `json:"messages"`
	ResponseMetadata referenceResponseMetadata `json:"response_metadata"`
}

type referenceResponseMetadata struct {
	NextCursor string `json:"next_cursor"`
}

func (r referenceResponse) coverage() messageCoverage {
	return messageCoverage{
		more:    r.HasMore || strings.TrimSpace(r.ResponseMetadata.NextCursor) != "",
		limited: r.IsLimited,
	}
}

type referenceChannel struct {
	raw json.RawMessage
	admission.NativeFlags
	ContextTeamID string            `json:"context_team_id"`
	Latest        *referenceMessage `json:"latest"`
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	IsArchived    bool              `json:"is_archived"`
	Topic         struct {
		Value string `json:"value"`
	} `json:"topic"`
	Purpose struct {
		Value string `json:"value"`
	} `json:"purpose"`
}

// Keep the delivered object, including absent or duplicate fields, separately
// from typed admission facts. Re-encoding those facts would invent evidence.
// Preserve normal JSON merging when a repeated catalog reuses a slice element.
func (c *referenceChannel) UnmarshalJSON(data []byte) error {
	type decodedChannel referenceChannel
	decoded := decodedChannel(*c)
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*c = referenceChannel(decoded)
	c.raw = append(json.RawMessage(nil), data...)
	return nil
}

type referenceUser struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	RealName string `json:"real_name"`
	IsBot    bool   `json:"is_bot"`
	TZ       string `json:"tz"`
	Profile  struct {
		RealName    string `json:"real_name"`
		DisplayName string `json:"display_name"`
		Title       string `json:"title"`
		Email       string `json:"email"`
	} `json:"profile"`
}

type referenceMessage struct {
	Channel         string            `json:"channel"`
	ContextTeamID   string            `json:"context_team_id"`
	SubMessage      *referenceMessage `json:"message"`
	PreviousMessage *referenceMessage `json:"previous_message"`
	Root            *referenceMessage `json:"root"`
	TS              string            `json:"ts"`
	ThreadTS        string            `json:"thread_ts"`
	User            string            `json:"user"`
	BotID           string            `json:"bot_id"`
	Username        string            `json:"username"`
	Text            string            `json:"text"`
	ReplyCount      int               `json:"reply_count"`
	LatestReply     string            `json:"latest_reply"`
	Reactions       []struct {
		Name  string `json:"name"`
		Count int    `json:"count"`
	} `json:"reactions"`
	Files []struct {
		Name     string `json:"name"`
		Title    string `json:"title"`
		Mimetype string `json:"mimetype"`
	} `json:"files"`
}

func (c *Client) referenceChannels(ctx context.Context, tools toolset, requireSuccess bool) ([]ChannelRecord, error) {
	return collectPages(c.maxPages, func(cursor string) (page[ChannelRecord], error) {
		raw, err := c.mcp.CallToolText(ctx, tools.searchChannels, map[string]any{
			"cursor": cursor,
			"limit":  min(c.searchLimit, 200),
		})
		if err != nil {
			return page[ChannelRecord]{}, err
		}
		var response referenceResponse
		if err := decodeReferenceResponse(raw, &response); err != nil {
			return page[ChannelRecord]{}, fmt.Errorf("decode reference Slack channels: %w", err)
		}
		if requireSuccess && !response.OK {
			return page[ChannelRecord]{}, errors.New("native MCP catalog did not report successful Slack response")
		}
		if response.Channels == nil {
			return page[ChannelRecord]{}, errors.New("native MCP catalog did not provide a channels array; page remains uncertified")
		}
		channels := make([]ChannelRecord, 0, len(response.Channels))
		for _, channel := range response.Channels {
			kind := "public_channel"
			if channel.IsPrivate {
				kind = "private_channel"
			}
			channels = append(channels, ChannelRecord{
				native:     &channel,
				ID:         channel.ID,
				Name:       channel.Name,
				Kind:       kind,
				Topic:      channel.Topic.Value,
				Purpose:    channel.Purpose.Value,
				IsPrivate:  channel.IsPrivate,
				IsArchived: channel.IsArchived,
			})
		}
		return page[ChannelRecord]{Items: channels, NextCursor: response.ResponseMetadata.NextCursor}, nil
	})
}

func (c *Client) referenceUsers(ctx context.Context, tools toolset) ([]UserRecord, error) {
	return collectPages(c.maxPages, func(cursor string) (page[UserRecord], error) {
		raw, err := c.mcp.CallToolText(ctx, tools.searchUsers, map[string]any{
			"cursor": cursor,
			"limit":  min(c.searchLimit, 200),
		})
		if err != nil {
			return page[UserRecord]{}, err
		}
		var response referenceResponse
		if err := decodeReferenceResponse(raw, &response); err != nil {
			return page[UserRecord]{}, fmt.Errorf("decode reference Slack users: %w", err)
		}
		if response.Members == nil {
			return page[UserRecord]{}, errors.New("native MCP users did not provide a members array; page remains uncertified")
		}
		users := make([]UserRecord, 0, len(response.Members))
		for _, user := range response.Members {
			users = append(users, UserRecord{
				ID:       user.ID,
				Name:     firstNonEmpty(user.Profile.DisplayName, user.Name),
				RealName: firstNonEmpty(user.Profile.RealName, user.RealName),
				Title:    user.Profile.Title,
				Email:    user.Profile.Email,
				Timezone: user.TZ,
				IsBot:    user.IsBot,
			})
		}
		return page[UserRecord]{Items: users, NextCursor: response.ResponseMetadata.NextCursor}, nil
	})
}

func (c *Client) referenceChannelMessages(ctx context.Context, tools toolset, workspaceID, channelID, oldest string, current func() (bool, error)) (channelPage, error) {
	raw, revoked, err := c.callMessages(ctx, tools.readChannel, map[string]any{
		"channel_id": channelID,
		"limit":      c.pageSize,
	}, current)
	if revoked {
		return channelPage{revoked: true}, nil
	}
	if err != nil {
		return channelPage{}, err
	}
	var response referenceResponse
	if err := decodeReferenceResponse(raw, &response); err != nil {
		return channelPage{}, fmt.Errorf("decode reference Slack channel history: %w", err)
	}
	if !response.OK {
		return channelPage{}, errors.New("native MCP history did not report successful Slack response")
	}
	if response.Messages == nil {
		return channelPage{}, errors.New("native MCP history did not provide a messages array; page remains uncertified")
	}
	if err := validateReferenceMessages(response.Messages, workspaceID, channelID, ""); err != nil {
		return channelPage{}, err
	}
	coverage := response.coverage()
	messages := make([]MessageRecord, 0, len(response.Messages))
	latest := ""
	for _, message := range response.Messages {
		latest, err = store.MaxMCPHistoryTS(latest, message.TS)
		if err != nil {
			return channelPage{}, err
		}
		if !timestampAtLeast(message.TS, oldest) {
			continue
		}
		messages = append(messages, referenceMessageRecord(channelID, message))
	}
	return channelPage{ChannelID: channelID, Messages: messages, LatestTS: latest, coverage: coverage}, nil
}

func (c *Client) referenceThreadMessages(ctx context.Context, tools toolset, workspaceID, channelID, threadTS string, current func() (bool, error)) (threadPage, error) {
	raw, revoked, err := c.callMessages(ctx, tools.readThread, map[string]any{
		"channel_id": channelID,
		"thread_ts":  threadTS,
	}, current)
	if revoked {
		return threadPage{revoked: true}, nil
	}
	if err != nil {
		return threadPage{}, err
	}
	var response referenceResponse
	if err := decodeReferenceResponse(raw, &response); err != nil {
		return threadPage{}, fmt.Errorf("decode reference Slack thread: %w", err)
	}
	if !response.OK {
		return threadPage{}, errors.New("native MCP replies did not report successful Slack response")
	}
	if response.Messages == nil {
		return threadPage{}, errors.New("native MCP replies did not provide a messages array; page remains uncertified")
	}
	if err := validateReferenceMessages(response.Messages, workspaceID, channelID, threadTS); err != nil {
		return threadPage{}, err
	}
	result := threadPage{coverage: response.coverage()}
	for i, message := range response.Messages {
		record := referenceMessageRecord(channelID, message)
		if message.TS == threadTS || i == 0 {
			if message.TS != threadTS {
				return threadPage{}, errors.New("MCP thread parent does not match requested conversation and timestamp")
			}
			record.ThreadTS = ""
			result.Parent = &record
			continue
		}
		record.ThreadTS = threadTS
		result.Replies = append(result.Replies, record)
	}
	if err := validateThreadPage(result, channelID, threadTS); err != nil {
		return threadPage{}, err
	}
	return result, nil
}

func decodeReferenceResponse(raw string, response *referenceResponse) error {
	if err := json.Unmarshal([]byte(raw), response); err != nil {
		return errors.New("invalid Slack API response")
	}
	if response.Error != "" {
		return errors.New("Slack API reported an error")
	}
	return nil
}

func referenceMessageRecord(channelID string, message referenceMessage) MessageRecord {
	authorID := firstNonEmpty(message.User, message.BotID)
	reactions := make([]string, 0, len(message.Reactions))
	for _, reaction := range message.Reactions {
		value := reaction.Name
		if reaction.Count > 0 {
			value += ":" + strconv.Itoa(reaction.Count)
		}
		reactions = append(reactions, value)
	}
	files := make([]string, 0, len(message.Files))
	for _, file := range message.Files {
		value := firstNonEmpty(file.Title, file.Name, file.Mimetype)
		if value != "" {
			files = append(files, value)
		}
	}
	return MessageRecord{
		ChannelID:     channelID,
		TS:            message.TS,
		ThreadTS:      message.ThreadTS,
		AuthorID:      authorID,
		AuthorName:    message.Username,
		Text:          message.Text,
		ReplyCount:    message.ReplyCount,
		LatestReply:   message.LatestReply,
		Reactions:     reactions,
		FileSummaries: files,
	}
}

func timestampAtLeast(value, oldest string) bool {
	oldest = strings.TrimSpace(oldest)
	if oldest == "" {
		return true
	}
	valueNumber, valueErr := strconv.ParseFloat(value, 64)
	oldestNumber, oldestErr := strconv.ParseFloat(oldest, 64)
	if valueErr == nil && oldestErr == nil {
		return valueNumber >= oldestNumber
	}
	return value >= oldest
}
