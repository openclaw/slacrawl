package store

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBlockIDUpgradeAndCleanup(t *testing.T) {
	ctx := t.Context()
	st := openBatchTestStore(t)
	payload := func(id, text string) string {
		return fmt.Sprintf(`{"blocks":[{"type":"rich_text","block_id":%[1]q,"elements":[{"block_id":%[1]q,"text":%[2]q}]}],"attachments":[{"blocks":[{"block_id":%[1]q}]}],"previous_message":{"blocks":[{"block_id":%[1]q}]}}`, id, text)
	}
	first := payload("abc", "A")
	other := payload("def", "A")
	for _, source := range []string{"api-bot", "api-user", "desktop-indexeddb"} {
		require.Equal(t, eventContent(source, first), eventContent(source, other))
		require.NotEqual(t, eventContent(source, first), eventContent(source, payload("abc", "B")))
		require.NotEqual(t, eventContent(source, `{"metadata":{"event_payload":{"block_id":"1"}}}`), eventContent(source, `{"metadata":{"event_payload":{"block_id":"2"}}}`))
		require.Equal(t, eventContent(source, `{"blocks":[{"type":"actions","block_id":"a","elements":[{"action_id":"save"}]}]}`), eventContent(source, `{"blocks":[{"type":"actions","block_id":"b","elements":[{"action_id":"save"}]}]}`))
		require.NotEqual(t, eventContent(source, `{"blocks":[{"action_id":"a"}]}`), eventContent(source, `{"blocks":[{"action_id":"b"}]}`))
	}
	require.NotEqual(t, eventContent("provider:test", first), eventContent("provider:test", other))
	now := time.Unix(1710000000, 0)
	msg := Message{ChannelID: "C1", TS: "1", WorkspaceID: "T1", SourceName: "api-bot", RawJSON: first, UpdatedAt: now}
	require.NoError(t, st.UpsertMessage(ctx, msg, nil))
	legacy := sha256.Sum256([]byte(normalizedEventContent(msg.SourceName, first, false)))
	_, err := st.DB().Exec("update message_event_observations set content_hash=?", legacy[:])
	require.NoError(t, err)
	head := journalHead(t, st)
	msg.UpdatedAt = now.Add(time.Second)
	msg.RawJSON = other
	require.NoError(t, st.UpsertMessage(ctx, msg, nil))
	require.Equal(t, head, journalHead(t, st))
	requireTableCount(t, st, "message_events", 1)

	for i, text := range []string{"A", "B", "B", "A", "A"} {
		_, err := st.DB().Exec(`insert into message_events(channel_id,ts,source_name,event_type,payload_json,created_at)
 values('C1','1','api-bot','message',?,?)`, payload(fmt.Sprint(i), text), formatDBTime(now.Add(time.Duration(i+2)*time.Second)))
		require.NoError(t, err)
	}
	for _, apply := range []bool{false, true} {
		n, err := st.DedupeMessageEvents(ctx, "", apply)
		require.NoError(t, err)
		require.EqualValues(t, 3, n)
	}
	n, err := st.DedupeMessageEvents(ctx, "", true)
	require.NoError(t, err)
	require.Zero(t, n)
	rows, err := st.QueryReadOnly(ctx, "select id,payload_json from message_events order by id")
	require.NoError(t, err)
	require.Equal(t, []map[string]any{
		{"id": int64(1), "payload_json": first},
		{"id": int64(3), "payload_json": payload("1", "B")},
		{"id": int64(5), "payload_json": payload("3", "A")},
	}, rows)
	var raw string
	require.NoError(t, st.DB().QueryRow("select raw_json from messages").Scan(&raw))
	require.Equal(t, first, raw)
	require.Equal(t, head, journalHead(t, st))
}

func TestReplayOnlyJournalsChangedRows(t *testing.T) {
	ctx := t.Context()
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"hi"}`, UpdatedAt: time.Unix(1710000000, 0)}
	mentions := []Mention{{Type: "user", TargetID: "U1", DisplayText: "first"}, {Type: "user", TargetID: "U1", DisplayText: "final"}}
	files := []MessageFile{{FileID: "F1", Name: "file", RawJSON: "{}"}}
	write := func(want ...string) {
		t.Helper()
		msg.UpdatedAt = msg.UpdatedAt.Add(time.Minute)
		msg.Files = append([]MessageFile{}, files...)
		head := journalHead(t, st)
		require.NoError(t, st.UpsertMessage(ctx, msg, mentions))
		var got []string
		for _, row := range journalRows(t, st, head) {
			got = append(got, row["table_name"].(string))
		}
		require.Equal(t, want, got)
	}
	write("messages", "message_mentions", "message_files")
	write()
	deleted := msg
	deleted.DeletedTS = msg.TS
	deleted.UpdatedAt = msg.UpdatedAt.Add(-time.Second)
	applied, err := st.MarkMessageDeletedWithRetention(ctx, deleted, nil)
	require.NoError(t, err)
	require.False(t, applied, "a delayed deletion must lose to the last replay")
	mentions[1].DisplayText = "changed"
	write("message_mentions")
	files[0].Title = "new title"
	write("message_files")
	removedMentions, removedFiles := mentions, files
	mentions, files = nil, nil
	write("message_mentions", "message_files")
	write()
	mentions, files = removedMentions, removedFiles
	write("message_mentions", "message_files")
	write()
	deleted.RawJSON = `{"deleted_ts":"1"}`
	deleted.UpdatedAt = msg.UpdatedAt.Add(time.Minute)
	require.NoError(t, st.MarkMessageDeleted(ctx, deleted, nil))
	head := journalHead(t, st)
	deleted.UpdatedAt = deleted.UpdatedAt.Add(time.Minute)
	require.NoError(t, st.MarkMessageDeleted(ctx, deleted, nil))
	require.Equal(t, head, journalHead(t, st))
	requireTableCount(t, st, "message_events", 2)
}

func TestDelayedReplayCannotLowerNativeTime(t *testing.T) {
	st := openBatchTestStore(t)
	ctx := t.Context()
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", RawJSON: "{}", UpdatedAt: time.Date(2026, 7, 17, 12, 0, 0, 0, time.UTC)}
	require.NoError(t, st.UpsertMessage(ctx, msg, nil))
	_, err := st.DB().Exec(`update messages set updated_at='2026-07-17T05:00:00.000000300-07:00'`)
	require.NoError(t, err)
	require.NoError(t, st.UpsertMessage(ctx, msg, nil))
	msg.DeletedTS = "1"
	msg.UpdatedAt = msg.UpdatedAt.Add(200 * time.Nanosecond)
	applied, err := st.MarkMessageDeletedWithRetention(ctx, msg, nil)
	require.NoError(t, err)
	require.False(t, applied)
}
