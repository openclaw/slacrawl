package slackapi

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/openclaw/slacrawl/internal/store"
	"github.com/stretchr/testify/require"
)

func TestBotMessageEventReplay(t *testing.T) {
	st := mustStore(t)
	now := time.Unix(1710000050, 0)
	write := func(fields string, want int) {
		t.Helper()
		now = now.Add(time.Minute)
		page, err := rawConversationMessages([]json.RawMessage{json.RawMessage(`{"ts":"1710000000.000001","user":"U1","type":"message",` + fields + `}`)})
		require.NoError(t, err)
		writes, err := pageWrites(page, "T1", "C1", SourceBot, 2, now, true)
		require.NoError(t, err)
		_, err = st.ApplyWriteBatch(t.Context(), store.WriteBatch{Messages: writes})
		require.NoError(t, err)
		var count int
		require.NoError(t, st.DB().QueryRow("select count(*) from message_events").Scan(&count))
		require.Equal(t, want, count)
	}
	history := `"text":"root","reply_count":2,"reactions":[{"name":"wave","count":2,"users":["U1","U2"]},{"name":"+1","count":1,"users":["U2"]}]`
	replies := `"text":"root","reply_count":2,"subscribed":true,"last_read":"123","unread_count":1,"reactions":[{"name":"+1","count":1,"users":["U2"]},{"name":"wave","count":2,"users":["U2","U1"]}]`
	for range 2 {
		write(history, 1)
		write(replies, 1)
	}
	changed := `"text":"root","reply_count":2,"reactions":[{"name":"+1","count":1,"users":["U2"]}]`
	write(changed, 2)
	write(changed, 2)
	write(history, 3)
	for range 2 {
		write(`"text":"new","edited":{"ts":"1710000030.000001","user":"U1"}`, 4)
	}
	for range 2 {
		write(`"subtype":"message_deleted","deleted_ts":"1710000000.000001"`, 5)
	}
}
