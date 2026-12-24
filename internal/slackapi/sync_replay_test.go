package slackapi

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/stretchr/testify/require"
)

func TestBotSyncUnchangedJournal(t *testing.T) {
	st := mustStore(t)
	now := time.Unix(1710000100, 0)
	client := primaryOwnerClient(t, config.Tokens{Bot: "fixture-bot"}, func(r *http.Request, _ url.Values) (any, error) {
		switch r.URL.Path {
		case "/users.list":
			return json.RawMessage(`{"ok":true,"members":[{"id":"U1","name":"user"}]}`), nil
		case "/conversations.history", "/conversations.replies":
			root := fmt.Sprintf(`{"type":"message","ts":"1710000000.000001","user":"U1","text":"hi <@U1>","reply_count":1,"latest_reply":"1710000001.000001","files":[{"id":"F1","name":"photo.jpg"}],"blocks":[{"type":"section","block_id":%q,"text":{"type":"mrkdwn","text":"hello"}}]}`, rand.Text()[:5])
			if r.URL.Path == "/conversations.replies" {
				root += `,{"type":"message","user":"U1","thread_ts":"1710000000.000001","ts":"1710000001.000001","text":"reply"}`
			}
			return json.RawMessage(`{"ok":true,"messages":[` + root + `]}`), nil
		}
		return primaryOwnerResponse(r.URL.Path), nil
	})
	client.now = func() time.Time { return now }
	run := func() {
		now = now.Add(time.Second)
		require.NoError(t, client.Sync(t.Context(), st, SyncOptions{}))
	}
	run()
	var head int64
	require.NoError(t, st.DB().QueryRow("select max(sequence) from native_changes").Scan(&head))
	_, err := st.DB().Exec(`create trigger reject_head_rewrite after update on message_event_heads begin select raise(abort,'repeated head'); end`)
	require.NoError(t, err)
	run()
	// One history attempt and completion, one fenced job and completion,
	// and the workspace success marker. Nothing scales with replayed bodies.
	var n int
	require.NoError(t, st.DB().QueryRow("select count(*) from native_changes where sequence>?", head).Scan(&n))
	require.Equal(t, 5, n)
	require.NoError(t, st.DB().QueryRow(`select count(*) from native_changes where sequence>? and
  (table_name<>'sync_state' or json_extract(key_json,'$.entity_type') not in ('thread_pending_v1','history_coverage_v1','workspace'))`, head).Scan(&n))
	require.Zero(t, n)
	for _, query := range []string{"select count(*) from message_mentions", "select count(*) from message_files", "select count(*) from messages where json_extract(raw_json,'$.blocks[0].block_id') is not null"} {
		require.NoError(t, st.DB().QueryRow(query).Scan(&n))
		require.Equal(t, 1, n)
	}
	require.NoError(t, st.DB().QueryRow("select count(*) from message_events").Scan(&n))
	require.Equal(t, 2, n)
}
