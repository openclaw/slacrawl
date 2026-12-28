package slackdesktop

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
)

func TestDesktopSyncUnchangedJournal(t *testing.T) {
	root := t.TempDir()
	state := admissionState("C1", map[string]any{"is_channel": true})
	state["members"] = map[string]any{"U1": map[string]any{"id": "U1", "team_id": "T1", "name": "user"}}
	writeAdmissionBlob(t, root, "state", state)
	db, err := leveldb.OpenFile(filepath.Join(root, localStorageDir), nil)
	require.NoError(t, err)
	require.NoError(t, db.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T1":{"id":"T1","name":"Team One","user_id":"U1"}}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T1::U1::persistedApiCalls"), []byte(`{"mark":{"method":"conversations.mark","args":{"channel":"C1","ts":"1"}}}`), nil))
	require.NoError(t, db.Close())
	st := admissionStore(t)
	run := func() {
		_, err := Ingest(t.Context(), st, root, IngestOptions{})
		require.NoError(t, err)
	}
	run()
	before, err := st.Status(t.Context())
	require.NoError(t, err)
	var head int64
	require.NoError(t, st.DB().QueryRow("select max(sequence) from native_changes").Scan(&head))
	_, err = st.DB().Exec(`create trigger reject_head_rewrite after update on message_event_heads begin select raise(abort,'repeated head'); end`)
	require.NoError(t, err)
	run()
	var next, events, mentions int64
	require.NoError(t, st.DB().QueryRow(`select max(sequence), (select count(*) from message_events), (select count(*) from message_mentions) from native_changes`).Scan(&next, &events, &mentions))
	require.Equal(t, head, next)
	require.EqualValues(t, 1, events)
	require.EqualValues(t, 1, mentions)
	after, err := st.Status(t.Context())
	require.NoError(t, err)
	require.True(t, after.LastSyncAt.After(before.LastSyncAt))
}
