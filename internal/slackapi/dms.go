package slackapi

import (
	"cmp"
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/slack-go/slack"
)

func (c *Client) fetchDMs(ctx context.Context, workspaceID string, skips *threadSkipTracker) ([]slack.Channel, error) {
	if c.tokens.User == "" {
		return nil, nil
	}

	var (
		cursor string
		out    []slack.Channel
		seen   = map[string]bool{}
	)
	for {
		channels, nextCursor, err := c.getConversations(ctx, c.tokens.User, &slack.GetConversationsParameters{
			Cursor:          cursor,
			ExcludeArchived: false,
			Limit:           200,
			Types:           []string{"im", "mpim"},
			TeamID:          workspaceID,
		})
		if err != nil {
			return nil, err
		}
		for _, channel := range channels {
			if dmChannelKind(channel) == "" {
				skips.RecordOmission()
				continue
			}
			out = append(out, channel)
		}
		if nextCursor == "" {
			return out, nil
		}
		if seen[nextCursor] {
			return nil, errors.New("conversations.list repeated cursor")
		}
		seen[nextCursor] = true
		cursor = nextCursor
	}
}

func dmChannelKind(ch slack.Channel) string {
	switch {
	case ch.IsIM:
		return "im"
	case ch.IsMpIM:
		return "mpim"
	default:
		return ""
	}
}

func dmChannelName(ch slack.Channel, userByID map[string]slack.User) string {
	switch dmChannelKind(ch) {
	case "im":
		return dmUserDisplayName(ch.User, userByID)
	case "mpim":
		parts := make([]string, 0, len(ch.Members))
		for _, memberID := range ch.Members {
			parts = append(parts, dmUserDisplayName(memberID, userByID))
		}
		sort.Strings(parts)
		const maxName = 40
		name := strings.Join(parts, ",")
		if runes := []rune(name); len(runes) > maxName {
			return string(runes[:maxName-3]) + "..."
		}
		return name
	default:
		if strings.TrimSpace(ch.Name) != "" {
			return ch.Name
		}
		return ch.ID
	}
}

func dmUserDisplayName(userID string, userByID map[string]slack.User) string {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return ""
	}
	user := userByID[userID]
	return cmp.Or(strings.TrimSpace(user.Profile.DisplayName), strings.TrimSpace(user.RealName), strings.TrimSpace(user.Name), userID)
}
