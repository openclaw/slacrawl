package slackdesktop

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDesktopMessageEventReplay(t *testing.T) {
	st := admissionStore(t)
	now := time.Unix(1710000050, 0)
	write := func(fields string, want int) {
		t.Helper()
		now = now.Add(time.Minute)
		var msg ReduxMessage
		require.NoError(t, json.Unmarshal([]byte(`{"ts":"1710000000.000001","user":"U1",`+fields+`}`), &msg))
		state := retentionReduxState("T1", "C1", []ReduxMessage{msg})
		require.NoError(t, ingestReduxStates(t.Context(), st, []ReduxDecodedState{state}, now, ingestFilter{}))
		var count int
		require.NoError(t, st.DB().QueryRow("select count(*) from message_events").Scan(&count))
		require.Equal(t, want, count)
	}
	for range 2 {
		write(`"text":"hello","attachments":[{"text":"hi","image_url":"https://files.slack.com/files-tmb/T-F/a.png?Expires=1&Signature=a"}]`, 1)
		write(`"text":"hello","attachments":[{"text":"hi","image_url":"https://files.slack.com/files-tmb/T-F/a.png?Expires=2&Signature=b"}]`, 1)
	}
	for range 2 {
		write(`"text":"new","edited":{"ts":"1710000060.000001"}`, 2)
	}
	for range 2 {
		write(`"text":"new","edited":{"ts":"1710000060.000001"},"reactions":[{"name":"eyes","count":2,"users":["U1","U2"]}]`, 3)
		write(`"text":"new","edited":{"ts":"1710000060.000001"},"reactions":[{"name":"eyes","count":2,"users":["U2","U1"]}]`, 3)
	}
	for range 2 {
		write(`"hidden":true,"subtype":"tombstone"`, 4)
	}
	var kind string
	require.NoError(t, st.DB().QueryRow("select event_type from message_events order by id desc limit 1").Scan(&kind))
	require.Equal(t, "message_deleted", kind)
	for range 2 {
		write(`"text":"thread","reply_count":1,"latest_reply":"1710000061.000001"`, 5)
	}
	write(`"text":"thread","reply_count":2,"latest_reply":"1710000061.000001"`, 6)
	write(`"text":"thread","reply_count":2,"latest_reply":"1710000062.000001"`, 7)

}
