package slackdesktop

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
)

func Ingest(ctx context.Context, st *store.Store, sourcePath string, opts IngestOptions) (Source, error) {
	source, extracted, err := readSnapshot(ctx, sourcePath)
	if err != nil || !source.Available {
		return source, err
	}
	if extracted.IndexedDB.NodeAvailable && extracted.IndexedDB.CandidateCount > 0 && extracted.IndexedDB.DecodedBlobCount == 0 {
		return Source{}, fmt.Errorf(
			"desktop IndexedDB: failed to decode all %d candidate blob(s): %s",
			extracted.IndexedDB.CandidateCount,
			formatDecodeFailures(extracted.IndexedDB.DecodeFailures),
		)
	}
	if opts.ExcludeDrafts {
		// Drafts also produce channel hints, summaries and legacy cleanup writes.
		// Remove them before any derived state reaches the archive.
		extracted.Drafts = nil
	}
	filter := newIngestFilter(opts)
	prepared, err := prepareDesktop(extracted, filter, opts.DMPolicy)
	if err != nil {
		return Source{}, err
	}
	extracted = prepared.data
	source.Admission = &prepared.summary
	source.Summary = extracted.RootState.Summary
	source.Local = localSummary(extracted)
	source.IndexedDB = extracted.IndexedDB

	now := time.Now().UTC()
	// Do not overwrite a decoded channel or member with a local hint just
	// to write the richer record back later in this same pass.
	decodedUsers := map[[2]string]bool{}
	decodedChannels := map[[2]string]bool{}
	for _, state := range prepared.redux {
		for _, member := range state.members {
			decodedUsers[[2]string{cmp.Or(member.TeamID, state.workspaceID), member.ID}] = true
		}
		for _, channel := range state.channels {
			decodedChannels[[2]string{channel.workspaceID, channel.value.ID}] = true
		}
	}
	statusByWorkspaceUser := map[string][]CustomStatus{}
	for _, status := range extracted.Statuses {
		key := status.WorkspaceID + ":" + status.UserID
		statusByWorkspaceUser[key] = append(statusByWorkspaceUser[key], status.Statuses...)
	}
	for teamID, team := range extracted.LocalConfig.Teams {
		if !filter.allowWorkspace(teamID) {
			continue
		}
		sanitized := team
		sanitized.Token = config.Redact(sanitized.Token)
		userPayload := map[string]any{
			"team":            sanitized,
			"custom_statuses": statusByWorkspaceUser[teamID+":"+team.UserID],
		}
		if err := st.UpsertWorkspace(ctx, store.Workspace{
			ID:        teamID,
			Name:      cmp.Or(sanitized.Name, teamID),
			Domain:    sanitized.Domain,
			RawJSON:   store.MarshalRaw(sanitized),
			UpdatedAt: now,
		}); err != nil {
			return Source{}, err
		}
		if team.UserID != "" && !decodedUsers[[2]string{teamID, team.UserID}] {
			if err := upsertDesktopUser(ctx, st, store.User{
				ID:          team.UserID,
				WorkspaceID: teamID,
				Name:        team.UserID,
				DisplayName: cmp.Or(team.Name, team.UserID),
				Title:       userTitle(statusByWorkspaceUser[teamID+":"+team.UserID]),
				RawJSON:     store.MarshalRaw(userPayload),
				UpdatedAt:   now,
			}); err != nil {
				return Source{}, err
			}
		}
	}

	channelHints := map[string]store.Channel{}
	for _, record := range prepared.recent {
		channelID, workspaceID := record.value.channelID, record.value.persistWorkspaceID
		resolvedWorkspaceID := record.workspaceID
		mergeChannelHint(channelHints, store.Channel{
			ID:          channelID,
			WorkspaceID: resolvedWorkspaceID,
			Name:        channelID,
			Kind:        "desktop_recent",
			RawJSON:     store.MarshalRaw(map[string]any{"workspace_id": resolvedWorkspaceID, "persist_workspace_id": workspaceID, "channel_id": channelID, "source": "recentlyJoinedChannels"}),
			UpdatedAt:   now,
		})
	}
	for _, record := range prepared.markers {
		marker, workspaceID := record.value, record.workspaceID
		mergeChannelHint(channelHints, store.Channel{
			ID:          marker.ChannelID,
			WorkspaceID: workspaceID,
			Name:        marker.ChannelID,
			Kind:        "desktop_mark",
			RawJSON:     store.MarshalRaw(marker),
			UpdatedAt:   now,
		})
	}
	draftBatch := store.WriteBatch{Messages: make([]store.MessageWrite, 0, len(extracted.Drafts))}
	type legacyDraftDeletion struct {
		workspaceID string
		channelID   string
		ts          string
	}
	legacyDraftDeletions := make([]legacyDraftDeletion, 0)
	for _, record := range prepared.drafts {
		draft, workspaceID := record.value, record.workspaceID
		channelID := draft.Destinations[0].ChannelID

		mergeChannelHint(channelHints, store.Channel{
			ID:          channelID,
			WorkspaceID: workspaceID,
			Name:        channelID,
			Kind:        "desktop_draft",
			RawJSON:     store.MarshalRaw(map[string]any{"workspace_id": workspaceID, "channel_id": channelID, "source": "draft"}),
			UpdatedAt:   now,
		})

		text := draftText(draft)
		if text == "" {
			continue
		}
		ts, legacyTS := draftTimestamps(draft)
		message := store.Message{
			ChannelID:      channelID,
			TS:             ts,
			WorkspaceID:    workspaceID,
			UserID:         cmp.Or(draft.UserID, extracted.LocalConfig.Teams[workspaceID].UserID),
			Subtype:        "desktop_draft",
			ClientMsgID:    draft.ClientDraftID,
			ThreadTS:       draft.Destinations[0].ThreadTS,
			Text:           text,
			NormalizedText: text,
			SourceRank:     3,
			SourceName:     draftSourceName,
			RawJSON:        store.MarshalRaw(draft),
			UpdatedAt:      now,
		}
		draftBatch.Messages = append(draftBatch.Messages, store.MessageWrite{
			Message:                message,
			SkipWorkspaceCollision: true,
		})
		if legacyTS != ts {
			legacyDraftDeletions = append(legacyDraftDeletions, legacyDraftDeletion{
				workspaceID: workspaceID,
				channelID:   channelID,
				ts:          legacyTS,
			})
		}
	}
	if len(draftBatch.Messages) > 0 {
		if _, err := st.ApplyWriteBatch(ctx, draftBatch); err != nil {
			return Source{}, err
		}
	}
	for _, deletion := range legacyDraftDeletions {
		if _, err := st.DeleteMessageBySource(ctx, deletion.workspaceID, deletion.channelID, deletion.ts, draftSourceName); err != nil {
			return Source{}, err
		}
	}
	for _, channel := range channelHints {
		if decodedChannels[[2]string{channel.WorkspaceID, channel.ID}] {
			continue
		}
		if err := st.UpsertChannel(ctx, channel); err != nil {
			return Source{}, err
		}
	}
	if err := ingestPreparedReduxStates(ctx, st, prepared.redux, now, filter); err != nil {
		return Source{}, err
	}

	for _, entry := range []struct{ kind, key, value string }{
		{"root_state", "path", source.Path},
		{"root_state", "app_teams", strings.Join(source.Summary.AppTeamsKeys, ",")},
		{"local_storage", "draft_count", strconv.Itoa(source.Local.DraftCount)},
		{"indexeddb", "object_stores", strings.Join(source.IndexedDB.ObjectStores, ",")},
		{"indexeddb", "decoded_state_count", strconv.Itoa(source.IndexedDB.DecodedStateCount)},
		{"local_storage", "workspace_count", strconv.Itoa(source.Local.WorkspaceCount)},
		{"local_storage", "activity_team_count", strconv.Itoa(source.Local.ActivityTeamCount)},
		{"local_storage", "recent_channel_count", strconv.Itoa(source.Local.RecentChannelCount)},
		{"local_storage", "read_marker_count", strconv.Itoa(source.Local.ReadMarkerCount)},
		{"local_storage", "custom_status_count", strconv.Itoa(source.Local.CustomStatusCount)},
	} {
		if err := st.SetSyncState(ctx, sourceName, entry.kind, entry.key, entry.value); err != nil {
			return Source{}, err
		}
	}
	if opts.DMPolicy != admission.Exclude {
		if err := st.SetSyncState(ctx, sourceName, "local_storage", "expandable_count", strconv.Itoa(source.Local.ExpandableCount)); err != nil {
			return Source{}, err
		}
	}

	for teamID, downloads := range extracted.RootState.Downloads {
		if !filter.allowWorkspace(teamID) {
			continue
		}
		if err := st.SetSyncState(ctx, sourceName, "downloads", teamID, strconv.Itoa(len(downloads))); err != nil {
			return Source{}, err
		}
	}
	// Separate workspace keys from arbitrary legacy channel-only keys. Users
	// and calls still share the existing per-workspace/channel overwrite order.
	markers := map[[2]string]string{}
	for _, record := range prepared.markers {
		markers[[2]string{record.workspaceID, record.value.ChannelID}] = record.value.TS
	}
	for identity, ts := range markers {
		key, _ := json.Marshal(identity)
		if err := st.SetSyncState(ctx, sourceName, "read_marker_v1", string(key), ts); err != nil {
			return Source{}, err
		}
	}
	for _, expandable := range extracted.Expandables {
		if !filter.allowWorkspace(expandable.WorkspaceID) {
			continue
		}
		if err := st.SetSyncState(ctx, sourceName, "expandables", expandable.WorkspaceID+":"+expandable.UserID, strconv.Itoa(len(expandable.Keys))); err != nil {
			return Source{}, err
		}
	}
	for _, status := range extracted.Statuses {
		if !filter.allowWorkspace(status.WorkspaceID) {
			continue
		}
		if err := st.SetSyncState(ctx, sourceName, "custom_status", status.WorkspaceID+":"+status.UserID, strconv.Itoa(len(status.Statuses))); err != nil {
			return Source{}, err
		}
	}

	if err := st.RecordDesktopSync(ctx); err != nil {
		return Source{}, err
	}
	return source, nil
}

func upsertDesktopUser(ctx context.Context, st *store.Store, user store.User) error {
	err := st.UpsertUser(ctx, user)
	if err != nil && store.IsWorkspaceCollision(err, "user") {
		return nil
	}
	return err
}

func localSummary(extracted ExtractedData) LocalStorageSummary {
	return LocalStorageSummary{
		WorkspaceCount:     len(extracted.LocalConfig.Teams),
		DraftCount:         len(extracted.Drafts),
		ActivityTeamCount:  len(extracted.Activity),
		RecentChannelCount: countRecentChannels(extracted.Recent),
		ReadMarkerCount:    len(extracted.ReadMarkers),
		CustomStatusCount:  countCustomStatuses(extracted.Statuses),
		ExpandableCount:    countExpandables(extracted.Expandables),
	}
}

func countRecentChannels(recent map[string][]string) int {
	total := 0
	for _, ids := range recent {
		total += len(ids)
	}
	return total
}

func countCustomStatuses(records []CustomStatusRecord) int {
	total := 0
	for _, record := range records {
		total += len(record.Statuses)
	}
	return total
}

func countExpandables(records []ExpandableRecord) int {
	total := 0
	for _, record := range records {
		total += len(record.Keys)
	}
	return total
}

func draftText(draft Draft) string {
	var builder strings.Builder
	for _, op := range draft.Ops {
		if text, ok := op.Insert.(string); ok {
			builder.WriteString(text)
		}
	}
	return strings.TrimSpace(builder.String())
}

func draftTimestamps(draft Draft) (current, legacy string) {
	id := cmp.Or(draft.ClientDraftID, draft.ID)
	if draft.WorkspaceID != "" {
		id = draft.WorkspaceID + ":" + id
	}
	updated := draft.LastUpdatedTS
	if updated <= 0 {
		updated = draft.LastUpdated
	}
	if updated <= 0 {
		return "draft:" + id, "draft:" + id
	}
	ts := strconv.FormatFloat(updated, 'f', -1, 64)
	// Older archives trimmed trailing zeroes even from whole seconds.
	old := strings.TrimRight(strings.TrimRight(ts, "0"), ".")
	return "draft:" + ts + ":" + id, "draft:" + old + ":" + id
}

func firstWorkspaceID(teams map[string]DesktopTeam) string {
	if len(teams) == 0 {
		return ""
	}
	return slices.Min(slices.Collect(maps.Keys(teams)))
}

func workspaceForDraft(teams map[string]DesktopTeam, draft Draft) string {
	for workspaceID, team := range teams {
		if team.UserID != "" && hasDraftForWorkspace(workspaceID, draft) {
			return workspaceID
		}
	}
	return ""
}

func hasDraftForWorkspace(workspaceID string, draft Draft) bool {
	for _, destination := range draft.Destinations {
		if isSlackConversationID(destination.ChannelID) || strings.Contains(destination.ChannelID, workspaceID) {
			return true
		}
	}
	return false
}

func persistContext(key string) (workspaceID string, userID string, ok bool) {
	parts := strings.Split(key, "::")
	if len(parts) < 4 {
		return "", "", false
	}
	return parts[1], parts[2], true
}

func userTitle(statuses []CustomStatus) string {
	active := activeStatus(statuses)
	if active == "" {
		return "desktop_local_user"
	}
	return "desktop_local_user | " + active
}

func activeStatus(statuses []CustomStatus) string {
	for _, status := range statuses {
		if !status.IsActive {
			continue
		}
		if status.Emoji != "" && status.Text != "" {
			return status.Emoji + " " + status.Text
		}
		if status.Text != "" {
			return status.Text
		}
		if status.Emoji != "" {
			return status.Emoji
		}
	}
	return ""
}

func mergeChannelHint(hints map[string]store.Channel, candidate store.Channel) {
	current, ok := hints[candidate.ID]
	if !ok || channelHintPriority(candidate.Kind) < channelHintPriority(current.Kind) {
		hints[candidate.ID] = candidate
		return
	}
	if current.WorkspaceID == "" && candidate.WorkspaceID != "" {
		current.WorkspaceID = candidate.WorkspaceID
	}
	if current.Name == "" && candidate.Name != "" {
		current.Name = candidate.Name
	}
	if current.RawJSON == "" || current.RawJSON == "{}" {
		current.RawJSON = candidate.RawJSON
	}
	current.UpdatedAt = candidate.UpdatedAt
	hints[candidate.ID] = current
}

func channelHintPriority(kind string) int {
	switch kind {
	case "desktop_draft":
		return 1
	case "desktop_recent":
		return 2
	case "desktop_mark":
		return 3
	default:
		return 100
	}
}
