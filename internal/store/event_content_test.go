package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEventContentPreservesChanges(t *testing.T) {
	for _, pair := range [][2]string{
		{`{"text":"A"}`, `{"text":"B"}`},
		{`{"x":9007199254740992}`, `{"x":9007199254740993}`},
		{`{"x":1,"x":2}`, `{"x":2}`},
		{`{"x":1}{}`, `{"x":1}`},
		{`{"reactions":[{"users":["A"]}]}`, `{"reactions":[{"users":["B"]}]}`},
		{`{"blocks":[1,2]}`, `{"blocks":[2,1]}`},
		{`{"files":[{"url_private":"https://files.slack.com/a?Signature=a&v=1"}]}`, `{"files":[{"url_private":"https://files.slack.com/a?Signature=b&v=2"}]}`},
		{`{"attachments":[{"image_url":"https://example.org/a?Signature=a"}]}`, `{"attachments":[{"image_url":"https://example.org/a?Signature=b"}]}`},
	} {
		require.NotEqual(t, eventContent("api-bot", pair[0]), eventContent("api-bot", pair[1]))
	}
	require.NotEqual(t, eventContent("provider:test", `{"last_read":"1"}`), eventContent("provider:test", `{"last_read":"2"}`))
}

func TestEventContentIgnoresRenewedFileCredentials(t *testing.T) {
	first := `{"files":[{"url_private":"https://files.slack.com/a?X-Amz-Signature=a&X-Amz-Date=20260101&X-Amz-Credential=example/20260101&X-Amz-Security-Token=one&v=1"}]}`
	renewed := `{"files":[{"url_private":"https://files.slack.com/a?X-Amz-Signature=b&X-Amz-Date=20260102&X-Amz-Credential=example/20260102&X-Amz-Security-Token=two&v=1"}]}`
	require.Equal(t, eventContent("api-bot", first), eventContent("api-bot", renewed))
}

func TestEventReplayAcrossDeletion(t *testing.T) {
	st, err := Open(t.TempDir() + "/db")
	require.NoError(t, err)
	defer st.Close()
	msg := Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", UpdatedAt: time.Now(), RawJSON: `{"text":"a"}`}
	deleted := msg
	deleted.DeletedTS = msg.TS
	deleted.RawJSON = `{"deleted_ts":"123.456"}`
	for _, state := range []Message{msg, deleted, msg, deleted} {
		for range 2 {
			require.NoError(t, st.UpsertMessage(t.Context(), state, nil))
		}
	}
	requireTableCount(t, st, "message_events", 4)
}

func TestEventCleanupRollsBackAcrossBatches(t *testing.T) {
	st, err := Open(t.TempDir() + "/db")
	require.NoError(t, err)
	defer st.Close()
	_, err = st.DB().Exec(`
with recursive events(i) as (values(1) union all select i+1 from events where i<1003)
insert into message_events(id,channel_id,ts,event_type,source_name,payload_json,created_at)
select i,'C1','1.0','message','api-bot','{}','same' from events;
create trigger interrupt_cleanup before delete on message_events when old.id=1003
begin select raise(abort, 'stop cleanup'); end;`)
	require.NoError(t, err)
	_, err = st.DedupeMessageEvents(t.Context(), "", true)
	require.ErrorContains(t, err, "stop cleanup")
	requireTableCount(t, st, "message_events", 1003)
	_, err = st.DB().Exec("drop trigger interrupt_cleanup")
	require.NoError(t, err)
	n, err := st.DedupeMessageEvents(t.Context(), "", true)
	require.NoError(t, err)
	require.EqualValues(t, 1002, n)
	requireTableCount(t, st, "message_events", 1)
}

func TestEventObservationOrderIndexed(t *testing.T) {
	st := openBatchTestStore(t)
	rows, err := st.DB().Query(`explain query plan select id from message_events
where channel_id='C1' and ts='123' and source_name='api-bot'
order by rtrim(created_at,'Z') desc, id desc limit 1`)
	require.NoError(t, err)
	defer rows.Close()
	var plan string
	for rows.Next() {
		var i, j, k int
		var detail string
		require.NoError(t, rows.Scan(&i, &j, &k, &detail))
		plan += detail
	}
	require.NoError(t, rows.Err())
	require.Contains(t, plan, "idx_message_events_observed")
	require.NotContains(t, plan, "TEMP B-TREE")
}

func TestEventReplayAfterDeleteFromAnotherSource(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{ChannelID: "C1", TS: "123.456", WorkspaceID: "T1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"A"}`, UpdatedAt: time.Now()}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	deleted := msg
	deleted.SourceName, deleted.SourceRank = "api-user", 1
	deleted.DeletedTS = msg.TS
	deleted.RawJSON = `{"deleted_ts":"123.456"}`
	deleted.UpdatedAt = msg.UpdatedAt.Add(time.Minute)
	require.NoError(t, st.MarkMessageDeleted(t.Context(), deleted, nil))
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	requireTableCount(t, st, "message_events", 2)
}

func TestEventReplayWithClockSkew(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now().Add(time.Hour)}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	for i, text := range []string{"b", "b", "a", "a"} {
		msg.UpdatedAt = time.Now()
		msg.RawJSON = `{"text":"` + text + `"}`
		require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
		requireTableCount(t, st, "message_events", int64(i/2+2))
	}
	requireTableCount(t, st, "message_events", 3)
}

func TestEventReplayAfterUpgradeFromSeparateTypeHeads(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now()}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	msg.RawJSON = `{"text":"b"}`
	msg.EditedTS = "2"
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	_, err := st.DB().Exec(`delete from message_event_observations;
update messages set raw_json='{"text":"a"}', edited_ts='', updated_at=?`, formatDBTime(msg.UpdatedAt.Add(time.Hour)))
	require.NoError(t, err)
	_, err = st.DB().Exec(`insert into message_events(channel_id,ts,event_type,source_name,payload_json,created_at)
select channel_id,ts,event_type,source_name,payload_json,created_at from message_events where event_type='message_changed'`)
	require.NoError(t, err)
	count, err := st.DedupeMessageEvents(t.Context(), "", true)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	msg.UpdatedAt = msg.UpdatedAt.Add(2 * time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	requireTableCount(t, st, "message_events", 3)
}

func TestEventReplayAfterLegacyWriter(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now()}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	_, err := st.DB().Exec(`update messages set raw_json='{"text":"b"}', updated_at=?`, formatDBTime(msg.UpdatedAt.Add(time.Minute)))
	require.NoError(t, err)
	_, err = st.DB().Exec(`insert into message_events(channel_id,ts,event_type,source_name,payload_json,created_at)
select channel_id,ts,'message',source_name,raw_json,updated_at from messages`)
	require.NoError(t, err)
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	requireTableCount(t, st, "message_events", 3)
}

func TestEventReplayAfterLegacyDeletion(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now()}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	_, err := st.DB().Exec(`update messages set deleted_ts='1', updated_at=?`, formatDBTime(msg.UpdatedAt.Add(time.Minute)))
	require.NoError(t, err)
	_, err = st.DB().Exec(`insert into message_events(channel_id,ts,event_type,source_name,payload_json,created_at)
select channel_id,ts,'message_deleted',source_name,'{"deleted_ts":"1"}',updated_at from messages`)
	require.NoError(t, err)
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	requireTableCount(t, st, "message_events", 3)
}

func TestEventReplayWithConflictingLegacyEvidence(t *testing.T) {
	for _, owner := range []string{"api-bot", "api-user"} {
		t.Run(owner, func(t *testing.T) {
			st := openBatchTestStore(t)
			now := time.Now().UTC()
			msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: now}
			require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
			changed := msg
			changed.RawJSON = `{"text":"b"}`
			changed.EditedTS = "2"
			changed.UpdatedAt = now.Add(time.Minute)
			if owner == "api-user" {
				changed.UpdatedAt = now.Add(-time.Minute)
			}
			require.NoError(t, st.UpsertMessage(t.Context(), changed, nil))
			_, err := st.DB().Exec(`delete from message_event_observations;
update messages set raw_json='{"text":"a"}',edited_ts='',source_name=?,updated_at=?`, owner, formatDBTime(now.Add(time.Hour)))
			require.NoError(t, err)
			msg.UpdatedAt = now.Add(2 * time.Hour)
			for range 2 {
				require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
			}
			requireTableCount(t, st, "message_events", 3)
		})
	}
}

func TestEventReplayLegacyOwnerHandoff(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now()}
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	msg.EditedTS = "2"
	msg.RawJSON = `{"text":"b"}`
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Minute)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	_, err := st.DB().Exec(`delete from message_event_observations;
update messages set raw_json='{"text":"a"}',edited_ts='',updated_at=?`, formatDBTime(msg.UpdatedAt.Add(time.Minute)))
	require.NoError(t, err)
	owner := msg
	owner.SourceName, owner.SourceRank = "api-user", 1
	require.NoError(t, st.UpsertMessage(t.Context(), owner, nil))
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	requireTableCount(t, st, "message_events", 4)
}

func TestEventReplayAfterUnloggedLegacyDeletion(t *testing.T) {
	st := openBatchTestStore(t)
	msg := Message{WorkspaceID: "T1", ChannelID: "C1", TS: "1", SourceName: "api-bot", SourceRank: 2, RawJSON: `{"text":"a"}`, UpdatedAt: time.Now()}
	deleted := msg
	deleted.RawJSON = `{"deleted_ts":"1"}`
	deleted.DeletedTS = "1"
	require.NoError(t, st.UpsertMessage(t.Context(), deleted, nil))
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Minute)
	require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	_, err := st.DB().Exec(`update messages set deleted_ts='1',updated_at=?`, formatDBTime(msg.UpdatedAt.Add(time.Minute)))
	require.NoError(t, err)
	msg.UpdatedAt = msg.UpdatedAt.Add(time.Hour)
	for range 2 {
		require.NoError(t, st.UpsertMessage(t.Context(), msg, nil))
	}
	requireTableCount(t, st, "message_events", 3)
}
