package slackdesktop

import "strings"

func newIngestFilter(opts IngestOptions) ingestFilter {
	f := ingestFilter{
		workspaceID:     strings.TrimSpace(opts.WorkspaceID),
		channels:        make(map[string]bool, len(opts.Channels)),
		excludeChannels: make(map[string]bool, len(opts.ExcludeChannels)),
	}
	for _, id := range opts.Channels {
		if id = strings.TrimSpace(id); id != "" {
			f.channels[id] = true
		}
	}
	for _, value := range opts.ExcludeChannels {
		value = strings.TrimSpace(value)
		if strings.HasPrefix(strings.ToLower(value), "id:") {
			value = value[len("id:"):]
		}
		if selector := normalizeChannelSelector(value); selector != "" {
			f.excludeChannels[selector] = true
		}
	}
	return f
}

func normalizeChannelSelector(value string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(value), "#"))
}

func (f ingestFilter) allowWorkspace(workspaceID string) bool {
	return f.workspaceID == "" || strings.TrimSpace(workspaceID) == f.workspaceID
}

func (f ingestFilter) allowChannelNames(workspaceID, channelID string, channelNames []string) bool {
	if !f.allowWorkspace(workspaceID) || len(f.channels) > 0 && !f.channels[strings.TrimSpace(channelID)] {
		return false
	}
	if len(f.excludeChannels) == 0 {
		return true
	}
	if f.excludeChannels[normalizeChannelSelector(channelID)] {
		return false
	}
	for _, name := range channelNames {
		if f.excludeChannels[normalizeChannelSelector(name)] {
			return false
		}
	}
	return true
}

func (f ingestFilter) workspaceIDs(ids []string) []string {
	if f.workspaceID == "" {
		return ids
	}
	filtered := make([]string, 0, len(ids))
	for _, id := range ids {
		if f.allowWorkspace(id) {
			filtered = append(filtered, id)
		}
	}
	return filtered
}

type channelNameHints map[string][]string

func channelNamesByWorkspaceID(states []ReduxDecodedState) channelNameHints {
	names := channelNameHints{}
	for _, state := range states {
		memberNames := state.memberNames()
		for _, channel := range state.Channels {
			workspaceID := channelContextWorkspaceID(channel.ContextTeamID, state.WorkspaceID)
			key := channelNameKey(workspaceID, channel.ID)
			if channel.ID == "" {
				continue
			}
			aliases := reduxResolvedChannelNames(channel, memberNames)
			if len(aliases) > 0 {
				names[key] = uniqueNonEmptyStrings(append(names[key], aliases...))
			}
		}
	}
	return names
}

func (h channelNameHints) get(workspaceID, channelID string) []string {
	return h[channelNameKey(workspaceID, channelID)]
}

func channelNameKey(workspaceID, channelID string) string {
	return strings.TrimSpace(workspaceID) + "\x00" + strings.TrimSpace(channelID)
}
