package slackapi

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/store"
)

func rateLimitClient(t *testing.T, handle func(*http.Request) (string, string)) *Client {
	t.Helper()
	return NewWithOptions(config.Tokens{Bot: "fixture-bot"}, "https://fixture.invalid/", &http.Client{
		Transport: primaryOwnerRoundTrip(func(r *http.Request) (*http.Response, error) {
			if err := r.ParseForm(); err != nil {
				return nil, err
			}
			body, delay := handle(r)
			resp := &http.Response{Request: r, Header: http.Header{}, StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}
			if delay != "" {
				resp.StatusCode = http.StatusTooManyRequests
				resp.Header.Set("Retry-After", delay)
			}
			return resp, nil
		}),
	})
}

const rateLimitCatalog = `{"ok":true,"channels":[{"id":"C1"},{"id":"C2"},{"id":"C3"},{"id":"C4"}]}`

func TestSyncRepeatedMethodLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		start := time.Now()
		var mu sync.Mutex
		var history, replies []time.Duration
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			mu.Lock()
			defer mu.Unlock()
			elapsed := time.Since(start)
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				history = append(history, elapsed)
				if elapsed < time.Minute {
					return "", "10"
				}
				return `{"ok":true,"messages":[{"ts":"1710000000.000000","reply_count":1}]}`, ""
			case "/conversations.replies":
				replies = append(replies, elapsed)
				if elapsed < 75*time.Second {
					return "", "5"
				}
				return `{"ok":true,"messages":[]}`, ""
			case "/users.list":
				return `{"ok":true,"members":[]}`, ""
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			}
		})
		err := client.Sync(t.Context(), st, SyncOptions{WorkspaceID: "T123", Concurrency: 4})
		t.Logf("elapsed %s, history %v, replies %v", time.Since(start), history, replies)
		require.NoError(t, err)
		require.Equal(t, 75*time.Second, time.Since(start))
		// In-flight requests can all see the first 429. Subsequent windows
		// need just one probe until Slack allows the method again.
		var probes []time.Duration
		for _, at := range history {
			if at > 0 && at < time.Minute {
				probes = append(probes, at)
			}
		}
		require.Equal(t, []time.Duration{10 * time.Second, 20 * time.Second, 30 * time.Second, 40 * time.Second, 50 * time.Second}, probes)
		for _, id := range []string{"C1", "C2", "C3", "C4"} {
			state, err := st.APIHistory(t.Context(), store.APIHistoryScope{SourceName: SourceBot, WorkspaceID: "T123", ChannelID: id})
			require.NoError(t, err)
			require.True(t, state.Complete)
			require.Nil(t, state.Pending)
		}
	})
}

func TestSyncRateLimitResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "archive.db")
		st, err := store.Open(path)
		require.NoError(t, err)
		defer func() { require.NoError(t, st.Close()) }()
		// C4 already has history but will be left unvisited in this run.
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "C4", WorkspaceID: "T123", UpdatedAt: time.Now()}))
		previous, err := st.BeginAPIHistory(ctx, store.APIHistoryScope{SourceName: SourceBot, WorkspaceID: "T123", ChannelID: "C4"}, store.APIHistoryOptions{}, slackTimestamp(time.Now().Add(-time.Hour)))
		require.NoError(t, err)
		require.NoError(t, st.CompleteAPIHistory(ctx, previous))
		var requests []string
		limited := true
		handle := func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				channel := r.Form.Get("channel")
				if r.Form.Get("cursor") == "" {
					requests = append(requests, channel)
					if channel == "C3" {
						return `{"ok":true,"messages":[{"ts":"1710000000.000000","text":"kept"}],"response_metadata":{"next_cursor":"older"}}`, ""
					}
				} else if limited {
					return "", "300"
				}
				return `{"ok":true,"messages":[]}`, ""
			case "/users.list":
				return `{"ok":true,"members":[]}`, ""
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			}
		}
		opts := SyncOptions{WorkspaceID: "T123", Concurrency: 1}
		start := time.Now()
		err = rateLimitClient(t, handle).Sync(ctx, st, opts)
		t.Logf("elapsed %s, history %v, error %v", time.Since(start), requests, err)
		var rate *slack.RateLimitedError
		require.ErrorAs(t, err, &rate)
		require.ErrorContains(t, err, "2 of 4 channels incomplete")
		require.Equal(t, 15*time.Minute, time.Since(start))
		require.Equal(t, []string{"C1", "C2", "C3"}, requests)
		scope := store.APIHistoryScope{SourceName: SourceBot, WorkspaceID: "T123", ChannelID: "C3"}
		state, err := st.APIHistory(ctx, scope)
		require.NoError(t, err)
		require.False(t, state.Complete)
		require.NotNil(t, state.Pending)
		rows, err := st.Messages(ctx, "T123", "C3", "", 10)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		_, err = st.GetSyncState(ctx, SourceBot, "workspace", "T123")
		require.Error(t, err)
		require.NoError(t, st.Close())
		st, err = store.Open(path)
		require.NoError(t, err)
		for _, id := range []string{"C1", "C2"} {
			done, err := readAPIHistory(ctx, st, SourceBot, "T123", id, "")
			require.NoError(t, err)
			require.True(t, done.Complete)
			require.Nil(t, done.Pending)
		}
		requests = nil
		limited = false
		require.NoError(t, rateLimitClient(t, handle).Sync(ctx, st, opts))
		require.Equal(t, []string{"C4", "C3", "C1", "C2"}, requests)
		state, err = st.APIHistory(ctx, scope)
		require.NoError(t, err)
		require.True(t, state.Complete)
		require.Nil(t, state.Pending)
	})
}

func TestMethodPauseSharedAcrossClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		dir := t.TempDir()
		start := time.Now()
		var firstCalls int
		first := rateLimitClient(t, func(r *http.Request) (string, string) {
			firstCalls++
			if firstCalls == 1 {
				return "", "10"
			}
			return mockAuth, ""
		})
		first.pauseDir = dir
		other := rateLimitClient(t, func(r *http.Request) (string, string) {
			if r.URL.Path == "/users.list" {
				return `{"ok":true,"members":[]}`, ""
			}
			return mockAuth, ""
		})
		other.pauseDir = dir
		done := make(chan error, 1)
		go func() {
			_, err := first.authTest(ctx, first.tokens.Bot)
			done <- err
		}()
		synctest.Wait()
		// The only shared state between these clients is the private cache.
		_, err := other.authTest(ctx, "fixture-user")
		require.NoError(t, err)
		_, err = other.getUsers(ctx, first.tokens.Bot)
		require.NoError(t, err)
		require.Zero(t, time.Since(start))

		short, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_, err = other.authTest(short, first.tokens.Bot)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 2*time.Second, time.Since(start))
		_, err = other.authTest(ctx, first.tokens.Bot)
		require.NoError(t, err)
		require.Equal(t, 10*time.Second, time.Since(start))
		require.NoError(t, <-done)
		require.Equal(t, 2, firstCalls)
	})
}

func TestSyncRateLimitAcrossMethods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		start := time.Now()
		var calls []string
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			calls = append(calls, r.URL.Path)
			switch r.URL.Path {
			case "/auth.test":
				if len(calls) == 1 {
					return "", "600"
				}
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				return `{"ok":true,"messages":[{"ts":"1710000000.000000","reply_count":1}]}`, ""
			case "/conversations.replies":
				return "", "301"
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			}
		})
		err := client.Sync(t.Context(), st, SyncOptions{Channels: []string{"C1"}})
		require.ErrorContains(t, err, "1 of 1 channels incomplete")
		require.Equal(t, 10*time.Minute, time.Since(start), "a wait that won't fit must not start")
		require.Equal(t, []string{"/auth.test", "/auth.test", "/conversations.list", "/conversations.history", "/conversations.replies"}, calls)
		state, err := readAPIHistory(t.Context(), st, SourceBot, "T123", "C1", "")
		require.NoError(t, err)
		require.False(t, state.Complete)
		require.NotNil(t, state.Pending)
	})
}

func TestSyncCancelsSharedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				return "", "60"
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			}
		})
		done := make(chan error, 1)
		go func() { done <- client.Sync(ctx, st, SyncOptions{Concurrency: 4}) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Zero(t, time.Since(start))
		for _, id := range []string{"C1", "C2", "C3", "C4"} {
			state, err := readAPIHistory(t.Context(), st, SourceBot, "T123", id, "")
			require.NoError(t, err)
			require.NotNil(t, state.Pending)
			require.False(t, state.Complete)
		}
	})
}

func TestSyncRateLimitCannotBecomeOptionalFailure(t *testing.T) {
	for _, phase := range []string{"user auth", "join"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := mustStore(t)
				client := rateLimitClient(t, func(r *http.Request) (string, string) {
					switch r.URL.Path {
					case "/auth.test":
						if r.Form.Get("token") == "fixture-user" {
							return "", "901"
						}
						return mockAuth, ""
					case "/conversations.list":
						return rateLimitCatalog, ""
					case "/conversations.history":
						if phase == "user auth" {
							if r.Form.Get("channel") == "C1" {
								return `{"ok":true,"messages":[]}`, ""
							}
							return `{"ok":true,"messages":[{"ts":"890000000.000000","reply_count":1}]}`, ""
						}
						return `{"ok":false,"error":"not_in_channel"}`, ""
					case "/conversations.join":
						return "", "901"
					default:
						t.Errorf("unexpected path %s", r.URL.Path)
						return "", ""
					}
				})
				opts := SyncOptions{Channels: []string{"C1"}}
				want := "1 of 1 channels incomplete"
				if phase == "user auth" {
					client.tokens.User = "fixture-user"
					opts.Channels = append(opts.Channels, "C2")
					want = "1 of 2 channels incomplete"
				}
				err := client.Sync(t.Context(), st, opts)
				require.ErrorContains(t, err, want)
				require.ErrorAs(t, err, new(*slack.RateLimitedError))
				if phase == "user auth" {
					for _, id := range opts.Channels {
						state, e := readAPIHistory(t.Context(), st, SourceBot, "T123", id, "")
						require.NoError(t, e)
						require.Equal(t, id == "C1", state.Complete)
						require.Equal(t, id == "C2", state.Pending != nil)
					}
				}
				_, err = st.GetSyncState(t.Context(), SourceBot, "workspace", "T123")
				require.Error(t, err)
			})
		})
	}
}

func TestSyncRateLimitResumesDMsBeforeCompletedRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		var history []string
		limited := true
		handle := func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				if r.Form.Get("types") == "im,mpim" {
					return `{"ok":true,"channels":[{"id":"D2","is_im":true,"user":"U2"},{"id":"D1","is_im":true,"user":"U1"},{"id":"D3","is_im":true,"user":"U3"}]}`, ""
				}
				return `{"ok":true,"channels":[{"id":"C1","is_channel":true}]}`, ""
			case "/users.list":
				return `{"ok":true,"members":[{"id":"U1","name":"test"}]}`, ""
			case "/conversations.history":
				id := r.Form.Get("channel")
				history = append(history, id)
				if limited && id == "D1" {
					return "", "901"
				}
				return `{"ok":true,"messages":[]}`, ""
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			}
		}
		run := func() error {
			client := rateLimitClient(t, handle)
			client.tokens.User = "fixture-user"
			return client.Sync(t.Context(), st, SyncOptions{WorkspaceID: "T123"})
		}
		require.ErrorContains(t, run(), "2 of 4 channels incomplete")
		limited = false
		require.NoError(t, run())
		require.Equal(t, []string{"C1", "D2", "D1", "D3", "D1", "C1", "D2"}, history)
	})
}

func TestSyncResumesDiscoveryBeforeRefreshingCompletedHistory(t *testing.T) {
	for _, phase := range []string{"users", "dms"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := mustStore(t)
				run := func() error {
					historyStarted := false
					client := rateLimitClient(t, func(r *http.Request) (string, string) {
						switch r.URL.Path {
						case "/auth.test":
							return mockAuth, ""
						case "/conversations.list":
							if r.Form.Get("types") != "im,mpim" {
								return `{"ok":true,"channels":[{"id":"C1","is_channel":true}]}`, ""
							}
							if phase == "dms" && historyStarted {
								return "", "240"
							}
							return `{"ok":true,"channels":[]}`, ""
						case "/users.list":
							if phase == "users" && historyStarted {
								return "", "240"
							}
							return `{"ok":true,"members":[{"id":"U1"}]}`, ""
						case "/conversations.history":
							if !historyStarted {
								historyStarted = true
								return "", "720"
							}
							return `{"ok":true,"messages":[]}`, ""
						}
						t.Errorf("unexpected path %s", r.URL.Path)
						return "", ""
					})
					client.tokens.User = "fixture-user"
					return client.Sync(t.Context(), st, SyncOptions{WorkspaceID: "T123"})
				}
				require.ErrorContains(t, run(), "0 of 1 channels incomplete")
				require.NoError(t, run())
			})
		})
	}
}

func TestSyncRefreshSurvivesOrdinaryFailure(t *testing.T) {
	for _, phase := range []string{"users", "dm history"} {
		t.Run(phase, func(t *testing.T) {
			st := mustStore(t)
			var history []string
			userCalls := 0
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					if r.Form.Get("types") == "im,mpim" {
						return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"}]}`, ""
					}
					return `{"ok":true,"channels":[{"id":"C1","is_channel":true}]}`, ""
				case "/conversations.history":
					id := r.Form.Get("channel")
					history = append(history, id)
					if id == "D1" {
						return `{"ok":true,"messages":[],"is_limited":true}`, ""
					}
					return `{"ok":true,"messages":[]}`, ""
				case "/users.list":
					userCalls++
					if phase == "users" {
						return `{"ok":false,"error":"missing_scope"}`, ""
					}
					return `{"ok":true,"members":[{"id":"U1"}]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			client.tokens.User = "fixture-user"
			want, order := "missing_scope", []string{"C1", "C1"}
			if phase == "dm history" {
				want, order = "history/message limit", []string{"C1", "D1", "D1", "C1"}
			}
			for range 2 {
				require.ErrorContains(t, client.Sync(t.Context(), st, SyncOptions{}), want)
			}
			require.Equal(t, order, history)
			require.Equal(t, 2, userCalls)
		})
	}
}

func TestSyncRefreshOrderAfterExhaustion(t *testing.T) {
	for _, phase := range []string{"older DM", "directory limited", "directory limited with DMs", "directory limited with exclusions"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := mustStore(t)
				var history []string
				var run int
				handle := func(r *http.Request) (string, string) {
					switch r.URL.Path {
					case "/auth.test":
						return mockAuth, ""
					case "/conversations.list":
						if r.Form.Get("types") == "im,mpim" {
							return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"}]}`, ""
						}
						return `{"ok":true,"channels":[{"id":"C1"},{"id":"C2"}]}`, ""
					case "/users.list":
						if phase != "older DM" && run == 2 {
							return "", "901"
						}
						return `{"ok":true,"members":[{"id":"U1","name":"known"}]}`, ""
					case "/conversations.history":
						id := r.Form.Get("channel")
						history = append(history, id)
						if phase == "older DM" && run == 2 && id == "C2" {
							return "", "901"
						}
						return `{"ok":true,"messages":[]}`, ""
					}
					t.Errorf("unexpected path %s", r.URL.Path)
					return "", ""
				}
				syncOnce := func() error {
					run++
					history = nil
					client := rateLimitClient(t, handle)
					client.now = func() time.Time { return time.Now().Add(time.Duration(run) * time.Hour) }
					if phase != "directory limited" {
						client.tokens.User = "fixture-user"
					}
					opts := SyncOptions{WorkspaceID: "T123"}
					if phase == "directory limited with exclusions" {
						opts.ExcludeChannels = []string{"excluded"}
					}
					if phase == "older DM" && run == 2 {
						// A narrower run leaves D1 at its earlier horizon.
						opts.Channels = []string{"C1", "C2"}
					}
					return client.Sync(t.Context(), st, opts)
				}
				require.NoError(t, syncOnce())
				require.ErrorAs(t, syncOnce(), new(*slack.RateLimitedError))
				if phase == "directory limited with DMs" {
					require.Equal(t, []string{"C1", "C2", "D1"}, history)
					rows, err := st.Channels(t.Context(), "T123", "D1", 1)
					require.NoError(t, err)
					require.Len(t, rows, 1)
					require.Equal(t, "known", rows[0].Name)
				} else {
					require.Equal(t, []string{"C1", "C2"}, history)
				}
				if phase == "older DM" {
					require.NoError(t, syncOnce())
					require.Equal(t, []string{"D1", "C2", "C1"}, history)
				}
			})
		})
	}
}

func TestCanceledWorkerDoesNotSpendUnusedPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			if r.URL.Path == "/auth.test" {
				return "", "600"
			}
			if time.Since(start) < 21*time.Minute {
				return "", "600"
			}
			return `{"ok":true,"members":[]}`, ""
		})
		client.run = new(syncRun)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err := client.authTest(ctx, client.tokens.Bot)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		// Local work between the canceled worker and the next API request.
		<-time.After(10 * time.Minute)
		_, err = client.getUsers(t.Context(), client.tokens.Bot)
		require.NoError(t, err)
		require.Equal(t, 21*time.Minute, time.Since(start))
	})
}

func TestPendingChannelDoesNotBlockHealthyRefresh(t *testing.T) {
	for _, tc := range []struct{ since, response, want string }{
		{"", `{"ok":false,"error":"missing_scope"}`, "missing_scope"},
		{"", `{"ok":true,"messages":[],"is_limited":true}`, "history/message limit"},
		{"1.000000", `{"ok":true,"messages":[{"ts":"1710000000.000000","reply_count":1}]}`, "thread_not_found"},
		{"", `{"ok":true,"messages":[],"response_metadata":{"next_cursor":"older"}}`, "slack conversations.history API response failed"},
		{"", `{"ok":true,"messages":null}`, "did not provide a collection array"},
		{"", `{"messages":[]}`, "did not report success"},
		{"", `{"ok":true,"messages":[{}]}`, "missing a timestamp"},
		{"", `{"ok":true,"messages":[123]}`, "message decode failed"},
		{"", `{"ok":true,"messages":"broken"}`, "response decode failed"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			st := mustStore(t)
			var history []string
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					return rateLimitCatalog, ""
				case "/conversations.history":
					id := r.Form.Get("channel")
					if r.Form.Get("cursor") != "" {
						return `{"ok":false,"error":"invalid_cursor"}`, ""
					}
					history = append(history, id)
					if id == "C2" {
						return tc.response, ""
					}
					return `{"ok":true,"messages":[]}`, ""
				case "/conversations.replies":
					return `{"ok":false,"error":"thread_not_found"}`, ""
				case "/users.list":
					return `{"ok":true,"members":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			for range 2 {
				require.ErrorContains(t, client.Sync(t.Context(), st, SyncOptions{Since: tc.since, Channels: []string{"C1", "C2"}}), tc.want)
			}
			require.Equal(t, []string{"C1", "C2", "C2", "C1"}, history)
		})
	}
}

func TestJoinRechecksOwnershipAfterSharedPause(t *testing.T) {
	first, second := historyAttemptStores(t)
	ctx := t.Context()
	var calls []string
	client := rateLimitClient(t, func(r *http.Request) (string, string) {
		calls = append(calls, r.URL.Path)
		return `{"ok":false,"error":"not_in_channel"}`, ""
	})
	client.pauseFor(client.tokens.Bot, "conversations.join").finish(false, time.Now(), time.Minute)
	client.sleep = func(context.Context, time.Duration) error {
		_, err := second.BeginAPIHistory(ctx, store.APIHistoryScope{SourceName: SourceBot, WorkspaceID: "T123", ChannelID: "C123"}, store.APIHistoryOptions{}, "1710000400.000000")
		return err
	}
	source := channelSyncSource{token: client.tokens.Bot, sourceName: SourceBot, sourceRank: 2, allowJoin: true}
	err := client.syncChannelMessagesWithSource(ctx, first, "T123", historyAttemptChannel(), store.APIHistoryOptions{}, time.Unix(1710000200, 0), threadSyncSource{}, source)
	require.ErrorIs(t, err, store.ErrAPIHistorySuperseded)
	require.Equal(t, []string{"/conversations.history"}, calls)
}

func TestRepeatedRateLimitGivesOtherChannelsATurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		var calls []string
		for run := 1; run <= 3; run++ {
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					return rateLimitCatalog, ""
				case "/users.list":
					return `{"ok":true,"members":[]}`, ""
				case "/conversations.history":
					id := r.Form.Get("channel")
					if id == "C2" && r.Form.Get("cursor") != "" {
						return "", "60"
					}
					calls = append(calls, id)
					if id == "C2" {
						return `{"ok":true,"messages":[{"ts":"1710000000.000000","text":"kept"}],"response_metadata":{"next_cursor":"older"}}`, ""
					}
					return `{"ok":true,"messages":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			if run == 2 {
				// A narrower schedule advances C1 between broad scans.
				require.NoError(t, client.Sync(t.Context(), st, SyncOptions{Channels: []string{"C1"}}))
			}
			err := client.Sync(t.Context(), st, SyncOptions{Channels: []string{"C1", "C2", "C3"}})
			require.ErrorAs(t, err, new(*slack.RateLimitedError))
		}
		require.Equal(t, []string{"C1", "C2", "C1", "C3", "C2", "C2"}, calls)
		state, err := readAPIHistory(t.Context(), st, SourceBot, "T123", "C2", "")
		require.NoError(t, err)
		require.False(t, state.Complete)
		require.NotNil(t, state.Pending)
	})
}

func TestStalledDMDoesNotHideUnvisitedDM(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		var calls []string
		for run := 1; run <= 2; run++ {
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					if r.Form.Get("types") == "im,mpim" {
						return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"},{"id":"D2","is_im":true,"user":"U2"}]}`, ""
					}
					return `{"ok":true,"channels":[{"id":"C1"}]}`, ""
				case "/users.list":
					return `{"ok":true,"members":[{"id":"U1"}]}`, ""
				case "/conversations.history":
					id := r.Form.Get("channel")
					calls = append(calls, id)
					if id == "D1" {
						return "", "901"
					}
					return `{"ok":true,"messages":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			client.tokens.User = "fixture-user"
			err := client.Sync(t.Context(), st, SyncOptions{WorkspaceID: "T123"})
			require.ErrorAs(t, err, new(*slack.RateLimitedError))
		}
		require.Equal(t, []string{"C1", "D1", "D2", "D1", "C1"}, calls)
	})
}

func TestSyncExhaustedJoinLetsSiblingHistoryFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		started := make(chan struct{})
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				if r.Form.Get("channel") == "C1" {
					return `{"ok":false,"error":"not_in_channel"}`, ""
				}
				close(started)
				select {
				case <-r.Context().Done():
				case <-time.After(time.Second):
				}
				return `{"ok":true,"messages":[]}`, ""
			case "/conversations.join":
				<-started
				return "", "901"
			}
			t.Errorf("unexpected path %s", r.URL.Path)
			return "", ""
		})
		err := client.Sync(t.Context(), st, SyncOptions{Channels: []string{"C1", "C2"}, Concurrency: 2})
		require.ErrorContains(t, err, "1 of 2 channels incomplete")
		state, err := readAPIHistory(t.Context(), st, SourceBot, "T123", "C2", "")
		require.NoError(t, err)
		require.True(t, state.Complete)
		require.Nil(t, state.Pending)
	})
}

func TestParallelPendingHistoryDoesNotAlwaysUseCatalogOrder(t *testing.T) {
	st := mustStore(t)
	ctx := t.Context()
	for _, id := range []string{"C1", "C2"} {
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: id, WorkspaceID: "T123", UpdatedAt: time.Now()}))
	}
	for _, first := range []string{"C2", "C1"} {
		for _, id := range []string{"C1", "C2"} {
			generation := "z"
			if id == first {
				generation = "a"
			}
			require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", id, "", store.APIHistoryState{
				Pending: new(""), PendingLatest: "1710000200.000000", Generation: generation,
			}))
		}
		var history []string
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				history = append(history, r.Form.Get("channel"))
				return `{"ok":true,"messages":[]}`, ""
			case "/users.list":
				return `{"ok":true,"members":[]}`, ""
			}
			t.Errorf("unexpected path %s", r.URL.Path)
			return "", ""
		})
		require.NoError(t, client.Sync(ctx, st, SyncOptions{Channels: []string{"C1", "C2"}}))
		require.Len(t, history, 2)
		require.Equal(t, first, history[0])
	}
}

func TestIncrementalRefusesUnqualifiedChannelWithoutBlockingRefresh(t *testing.T) {
	st := mustStore(t)
	ctx := t.Context()
	require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "C1", WorkspaceID: "T123", UpdatedAt: time.Now()}))
	require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", "C1", "", store.APIHistoryState{Complete: true, Latest: "1710000200.000000"}))
	var history []string
	client := rateLimitClient(t, func(r *http.Request) (string, string) {
		switch r.URL.Path {
		case "/auth.test":
			return mockAuth, ""
		case "/conversations.list":
			return rateLimitCatalog, ""
		case "/conversations.history":
			history = append(history, r.Form.Get("channel"))
			return `{"ok":true,"messages":[]}`, ""
		}
		t.Errorf("unexpected path %s", r.URL.Path)
		return "", ""
	})
	err := client.Sync(ctx, st, SyncOptions{WorkspaceID: "T123", Incremental: true, Channels: []string{"C1", "C2"}})
	require.ErrorIs(t, err, store.ErrAPIHistoryUnqualified)
	require.Equal(t, []string{"C1"}, history)
	state, err := readAPIHistory(ctx, st, SourceBot, "T123", "C2", "")
	require.NoError(t, err)
	require.Zero(t, state)
}

func TestOverBudgetPauseSurvivesRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		st := mustStore(t)
		var calls []string
		start := time.Now()
		request := func() error {
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					return rateLimitCatalog, ""
				case "/users.list":
					return `{"ok":true,"members":[]}`, ""
				case "/conversations.history":
					calls = append(calls, r.Form.Get("channel"))
					if len(calls) == 1 {
						return "", "1200"
					}
					return `{"ok":true,"messages":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			client.pauseDir = dir
			return client.Sync(t.Context(), st, SyncOptions{Channels: []string{"C1", "C2"}})
		}
		require.ErrorAs(t, request(), new(*slack.RateLimitedError))
		require.ErrorAs(t, request(), new(*slack.RateLimitedError))
		require.Equal(t, []string{"C1"}, calls)
		next, err := readAPIHistory(t.Context(), st, SourceBot, "T123", "C2", "")
		require.NoError(t, err)
		require.Zero(t, next)
		<-time.After(6 * time.Minute)
		require.NoError(t, request())
		require.Equal(t, 20*time.Minute, time.Since(start))
		require.Equal(t, []string{"C1", "C2", "C1"}, calls)
	})
}

func TestTiedPendingChannelCanReachRepliesBeforeFasterPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		ctx := t.Context()
		for id, generation := range map[string]string{"C1": "b", "C2": "a", "C3": "c"} {
			require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: id, WorkspaceID: "T123", UpdatedAt: time.Now()}))
			require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", id, "", store.APIHistoryState{
				Pending: new(""), PendingLatest: "900000000.000000", Generation: generation,
			}))
		}
		require.NoError(t, st.SetSyncState(ctx, SourceUser, store.ThreadPendingEntityType, `["T123","C3","890000000.000000"]`, "existing"))
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/conversations.history":
				if r.Form.Get("channel") == "C2" {
					<-time.After(time.Second)
				}
				return `{"ok":true,"messages":[{"ts":"890000000.000000","reply_count":1}]}`, ""
			case "/conversations.replies":
				if r.Form.Get("channel") == "C1" {
					return "", "901"
				}
				return `{"ok":true,"messages":[]}`, ""
			}
			t.Errorf("unexpected path %s", r.URL.Path)
			return "", ""
		})
		err := client.Sync(ctx, st, SyncOptions{Channels: []string{"C1", "C2", "C3"}, Concurrency: 2})
		require.ErrorContains(t, err, "2 of 3 channels incomplete")
		state, err := readAPIHistory(ctx, st, SourceBot, "T123", "C2", "")
		require.NoError(t, err)
		require.True(t, state.Complete)
		require.Nil(t, state.Pending)
		blocked, err := readAPIHistory(ctx, st, SourceBot, "T123", "C3", "")
		require.NoError(t, err)
		require.Equal(t, "900000000.000000", blocked.PendingLatest, "work blocked before replies retains its previous turn")
	})
}

func TestLongerPauseWakesDeferredWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		start := time.Now()
		client := rateLimitClient(t, func(*http.Request) (string, string) {
			t.Fatal("neither request should dispatch")
			return "", ""
		})
		client.run = new(syncRun)
		pause := client.pauseFor(client.tokens.Bot, "auth.test")
		pause.finish(false, start, time.Minute)
		done := make(chan error, 1)
		go func() { _, err := client.authTest(ctx, client.tokens.Bot); done <- err }()
		synctest.Wait()
		pause.finish(false, time.Now(), 20*time.Minute)
		_, err := client.authTest(ctx, client.tokens.Bot)
		require.ErrorAs(t, err, new(*slack.RateLimitedError))
		require.ErrorAs(t, <-done, new(*slack.RateLimitedError))
		require.Zero(t, time.Since(start))
	})
}

func TestPendingPrimaryHistoryGetsATurnBeforeDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		ctx := t.Context()
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "C1", WorkspaceID: "T123", UpdatedAt: time.Now()}))
		require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", "C1", "", store.APIHistoryState{Pending: new(""), PendingLatest: "900000000.000000", Generation: "pending"}))
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "D1", Kind: "im", Name: "excluded", WorkspaceID: "T123", UpdatedAt: time.Now()}))
		require.NoError(t, seedAPIHistory(ctx, st, SourceUser, "T123", "D1", "", store.APIHistoryState{Complete: true, Latest: "890000000.000000"}))
		var users, history int
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				return rateLimitCatalog, ""
			case "/users.list":
				users++
				if users == 1 && history == 0 {
					return "", "720"
				}
				return `{"ok":true,"members":[{"id":"U1"}]}`, ""
			case "/conversations.history":
				history++
				if history == 1 {
					return "", "240"
				}
				return `{"ok":true,"messages":[]}`, ""
			}
			t.Errorf("unexpected path %s", r.URL.Path)
			return "", ""
		})
		client.tokens.User = "fixture-user"
		require.NoError(t, client.Sync(ctx, st, SyncOptions{Channels: []string{"C1", "D1"}, ExcludeChannels: []string{"EXCLUDED"}}))
		require.Equal(t, 2, history)
	})
}

func TestOlderPendingDMGetsWaitBudgetBeforeNewerPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		ctx := t.Context()
		for _, seed := range []struct{ id, kind, source, horizon string }{
			{"C1", "public_channel", SourceBot, "900000020.000000"},
			{"D1", "im", SourceUser, "900000010.000000"},
		} {
			require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: seed.id, Kind: seed.kind, WorkspaceID: "T123", UpdatedAt: time.Now()}))
			require.NoError(t, seedAPIHistory(ctx, st, seed.source, "T123", seed.id, "", store.APIHistoryState{Pending: new(""), PendingLatest: seed.horizon, Generation: "pending"}))
		}
		var history []string
		client := rateLimitClient(t, func(r *http.Request) (string, string) {
			switch r.URL.Path {
			case "/auth.test":
				return mockAuth, ""
			case "/conversations.list":
				if r.Form.Get("types") == "im,mpim" {
					return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"}]}`, ""
				}
				return `{"ok":true,"channels":[{"id":"C1"}]}`, ""
			case "/users.list":
				return `{"ok":true,"members":[{"id":"U1"}]}`, ""
			case "/conversations.history":
				id := r.Form.Get("channel")
				history = append(history, id)
				if id == "C1" {
					return "", "900"
				}
				if len(history) == 1 || history[len(history)-2] != "D1" {
					return "", "60"
				}
				return `{"ok":true,"messages":[]}`, ""
			}
			t.Errorf("unexpected path %s", r.URL.Path)
			return "", ""
		})
		client.tokens.User = "fixture-user"
		err := client.Sync(ctx, st, SyncOptions{WorkspaceID: "T123"})
		require.ErrorContains(t, err, "1 of 2 channels incomplete")
		require.Equal(t, []string{"D1", "D1", "C1"}, history)
	})
}

func TestInterruptedDiscoveryGetsFirstTurnNextRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		dir := "" // no OS user cache
		st := mustStore(t)
		var dmCalls int
		for range 2 {
			primaryCatalog := false
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					if r.Form.Get("types") == "im,mpim" {
						dmCalls++
						if dmCalls <= 2 {
							return "", "60"
						}
						return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"}]}`, ""
					}
					if !primaryCatalog && dmCalls < 3 {
						primaryCatalog = true
						return "", "900"
					}
					return `{"ok":true,"channels":[{"id":"C1"}]}`, ""
				case "/users.list":
					return `{"ok":true,"members":[{"id":"U1"}]}`, ""
				case "/conversations.history":
					if r.Form.Get("channel") == "C1" {
						return "", "901"
					}
					return `{"ok":true,"messages":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			client.tokens.User = "fixture-user"
			client.pauseDir = dir
			require.ErrorAs(t, client.Sync(ctx, st, SyncOptions{}), new(*slack.RateLimitedError))
			<-time.After(30 * time.Minute)
		}
		state, err := readAPIHistory(ctx, st, SourceUser, "T123", "D1", "")
		require.NoError(t, err)
		require.True(t, state.Complete)
	})
}

func TestInvalidPendingCheckpointDoesNotBlockPeers(t *testing.T) {
	st := mustStore(t)
	ctx := t.Context()
	for _, id := range []string{"C1", "C2"} {
		require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: id, WorkspaceID: "T123", UpdatedAt: time.Now()}))
	}
	require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", "C1", "", store.APIHistoryState{Complete: true, Latest: "1710000200.000000"}))
	require.NoError(t, seedAPIHistory(ctx, st, SourceBot, "T123", "C2", "", store.APIHistoryState{Complete: true}))
	var history []string
	client := rateLimitClient(t, func(r *http.Request) (string, string) {
		switch r.URL.Path {
		case "/auth.test":
			return mockAuth, ""
		case "/conversations.list":
			return rateLimitCatalog, ""
		case "/conversations.history":
			history = append(history, r.Form.Get("channel"))
			return `{"ok":true,"messages":[]}`, ""
		}
		t.Errorf("unexpected path %s", r.URL.Path)
		return "", ""
	})
	err := client.Sync(ctx, st, SyncOptions{Channels: []string{"C1", "C2"}})
	require.ErrorContains(t, err, "invalid API history checkpoint")
	require.Equal(t, []string{"C1"}, history)
	_, err = readAPIHistory(ctx, st, SourceBot, "T123", "C2", "")
	require.ErrorContains(t, err, "invalid API history checkpoint")
}

func TestRateLimitedRepliesStayPendingUntilTraversal(t *testing.T) {
	for _, since := range []string{"", "1.000000"} {
		t.Run("since="+since, func(t *testing.T) {
			ctx := t.Context()
			st := mustStore(t)
			var calls int
			for run := 1; run <= 4; run++ {
				client := rateLimitClient(t, func(r *http.Request) (string, string) {
					switch r.URL.Path {
					case "/auth.test":
						if run == 2 && r.Form.Get("token") == "fixture-user" {
							return `{"ok":false,"error":"invalid_auth"}`, ""
						}
						return mockAuth, ""
					case "/conversations.list":
						if r.Form.Get("types") == "im,mpim" {
							return `{"ok":true,"channels":[]}`, ""
						}
						return rateLimitCatalog, ""
					case "/users.list":
						return `{"ok":true,"members":[]}`, ""
					case "/conversations.history":
						if since == "" && run > 1 {
							return `{"ok":true,"messages":[{"ts":"890000000.000000"}]}`, ""
						}
						return `{"ok":true,"messages":[{"ts":"890000000.000000","reply_count":1}]}`, ""
					case "/conversations.replies":
						calls++
						if run == 1 {
							if r.Form.Get("cursor") == "" {
								return `{"ok":true,"messages":[{"ts":"890000001.000000","thread_ts":"890000000.000000"}],"response_metadata":{"next_cursor":"second"}}`, ""
							}
							return "", "901"
						}
						if run == 3 {
							return `{"ok":false,"error":"missing_scope"}`, ""
						}
						return `{"ok":true,"messages":[]}`, ""
					}
					t.Errorf("unexpected path %s", r.URL.Path)
					return "", ""
				})
				client.tokens.User = "fixture-user"
				err := client.Sync(ctx, st, SyncOptions{Channels: []string{"C1"}, Since: since})
				state, readErr := readAPIHistory(ctx, st, SourceBot, "T123", "C1", since)
				require.NoError(t, readErr)
				require.Equal(t, run == 4, state.Complete)
				require.Equal(t, run != 4, state.Pending != nil)
				if run == 4 {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			}
			require.Equal(t, 4, calls)
		})
	}
}

func TestRepairDoesNotClearInterruptedReplies(t *testing.T) {
	ctx := t.Context()
	st := mustStore(t)
	client := rateLimitClient(t, func(r *http.Request) (string, string) {
		switch r.URL.Path {
		case "/auth.test":
			return mockAuth, ""
		case "/conversations.list":
			return `{"ok":true,"channels":[{"id":"C1"}]}`, ""
		case "/conversations.history":
			return `{"ok":true,"messages":[{"ts":"890000000.000000","reply_count":1}]}`, ""
		case "/conversations.replies":
			return "", "901"
		}
		t.Errorf("unexpected path %s", r.URL.Path)
		return "", ""
	})
	require.ErrorAs(t, client.Sync(ctx, st, SyncOptions{}), new(*slack.RateLimitedError))
	_ = client.repairWorkspace(ctx, st, "T123")
	state, err := readAPIHistory(ctx, st, SourceBot, "T123", "C1", "")
	require.NoError(t, err)
	require.False(t, state.Complete)
	require.NotNil(t, state.Pending)
}

func TestBlockedBotCatalogAllowsUserDMs(t *testing.T) {
	ctx := t.Context()
	st := mustStore(t)
	client := rateLimitClient(t, func(r *http.Request) (string, string) {
		switch r.URL.Path {
		case "/auth.test":
			return mockAuth, ""
		case "/conversations.list":
			if r.Form.Get("token") == "fixture-bot" {
				return "", "901"
			}
			return `{"ok":true,"channels":[{"id":"D1","is_im":true,"user":"U1"}]}`, ""
		case "/users.list":
			return `{"ok":true,"members":[{"id":"U1"}]}`, ""
		case "/conversations.history":
			return `{"ok":true,"messages":[]}`, ""
		}
		t.Errorf("unexpected path %s", r.URL.Path)
		return "", ""
	})
	client.tokens.User = "fixture-user"
	require.ErrorAs(t, client.Sync(ctx, st, SyncOptions{}), new(*slack.RateLimitedError))
	state, err := readAPIHistory(ctx, st, SourceUser, "T123", "D1", "")
	require.NoError(t, err)
	require.True(t, state.Complete)
	_, err = st.GetSyncState(ctx, SourceBot, "workspace", "T123")
	require.Error(t, err)
}

func TestAbsentDMDoesNotKeepPrimaryBehindDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := mustStore(t)
		ctx := t.Context()
		for _, seed := range []struct{ id, kind, source, horizon string }{
			{"C1", "public_channel", SourceBot, "900000020.000000"},
			{"D1", "im", SourceUser, "900000010.000000"},
		} {
			require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: seed.id, Kind: seed.kind, WorkspaceID: "T123", UpdatedAt: time.Now()}))
			require.NoError(t, seedAPIHistory(ctx, st, seed.source, "T123", seed.id, "", store.APIHistoryState{Pending: new(""), PendingLatest: seed.horizon, Generation: "pending"}))
		}
		for run := 1; run <= 2; run++ {
			var users, history int
			client := rateLimitClient(t, func(r *http.Request) (string, string) {
				switch r.URL.Path {
				case "/auth.test":
					return mockAuth, ""
				case "/conversations.list":
					if r.Form.Get("types") == "im,mpim" {
						return `{"ok":true,"channels":[]}`, ""
					}
					return `{"ok":true,"channels":[{"id":"C1"}]}`, ""
				case "/users.list":
					users++
					if users == 1 && history == 0 {
						return "", "720"
					}
					return `{"ok":true,"members":[{"id":"U1"}]}`, ""
				case "/conversations.history":
					history++
					if history == 1 {
						return "", "240"
					}
					return `{"ok":true,"messages":[]}`, ""
				}
				t.Errorf("unexpected path %s", r.URL.Path)
				return "", ""
			})
			client.tokens.User = "fixture-user"
			err := client.Sync(ctx, st, SyncOptions{WorkspaceID: "T123"})
			if run == 1 {
				require.ErrorAs(t, err, new(*slack.RateLimitedError))
			} else {
				require.NoError(t, err)
			}
		}
	})
}
