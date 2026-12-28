package slackdesktop

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/store"
)

func TestLoadRootState(t *testing.T) {
	path := filepath.Join("..", "..", "testdata", "desktop", "root-state.json")
	root, err := LoadRootState(path)
	require.NoError(t, err)
	require.Equal(t, 2, root.Summary.WorkspaceCount)
	require.Equal(t, 1, root.Summary.TeamsCount)
	require.Equal(t, 2, len(root.Summary.AppTeamsKeys))
	require.Equal(t, 1, root.Summary.DownloadTeamCount)
	require.Equal(t, 1, root.Summary.DownloadItemCount)
}

func TestParseLocalStorage(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "leveldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	require.NoError(t, err)
	require.NoError(t, db.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111","token":"xoxc-secret"}}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T111::U111::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C111","thread_ts":"1710000000.000100"}],"ops":[{"insert":"hello "},{"insert":"world"}],"last_updated_ts":1710000001.000200}}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.comactivitySession_T111"), []byte(`{"session-1":{"id":"session-1","startTime":1,"lastActivity":2,"lastLogged":3}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T111::U111::customStatus"), []byte(`{"status-1":{"id":"status-1","user_id":"U111","text":"Heads down","emoji":":spiral_calendar_pad:","is_active":true,"date_created":10}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T111::U111::persistedApiCalls"), []byte(`{"mark-1":{"method":"conversations.mark","persistKey":"mark-1","reason":"viewed","args":{"channel":"C111","ts":"1710000002.000300"}}}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T111::U111::expandables"), []byte(`{"attach_text_1710000002.000300Channel":true,"inline_files_msg_1710000002_123Channel":true}`), nil))
	require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::T111::U111::recentlyJoinedChannels"), []byte(`{"C222":{},"C333":{}}`), nil))
	require.NoError(t, db.Close())

	data, err := ParseLocalStorage(dbPath)
	require.NoError(t, err)
	require.Equal(t, LocalStorageSummary{
		WorkspaceCount: 1, DraftCount: 1, ActivityTeamCount: 1, RecentChannelCount: 2,
		ReadMarkerCount: 1, CustomStatusCount: 1, ExpandableCount: 2,
	}, localSummary(data))
	require.Equal(t, "Team One", data.LocalConfig.Teams["T111"].Name)
	require.Equal(t, "hello world", draftText(data.Drafts[0]))
	require.Equal(t, "T111", data.Drafts[0].WorkspaceID)
	require.Equal(t, "U111", data.Drafts[0].UserID)
	require.Len(t, data.ReadMarkers, 1)
	require.Equal(t, ReadMarker{WorkspaceID: "T111", UserID: "U111", ChannelID: "C111", TS: "1710000002.000300", Reason: "viewed", PersistKey: "mark-1"}, data.ReadMarkers[0])
	require.Len(t, data.Statuses, 1)
	require.Equal(t, "Heads down", data.Statuses[0].Statuses[0].Text)
	require.Len(t, data.Expandables, 1)
	require.Equal(t, []string{"attach_text_1710000002.000300Channel", "inline_files_msg_1710000002_123Channel"}, data.Expandables[0].Keys)
}

func TestDraftTimestamps(t *testing.T) {
	for _, tc := range []struct {
		draft           Draft
		current, legacy string
	}{
		{Draft{WorkspaceID: "T111", ClientDraftID: "C111", LastUpdatedTS: 1710000001.000200, LastUpdated: 12}, "draft:1710000001.0002:T111:C111", "draft:1710000001.0002:T111:C111"},
		{Draft{WorkspaceID: "T222", ClientDraftID: "C111", LastUpdatedTS: 1710000001.000200}, "draft:1710000001.0002:T222:C111", "draft:1710000001.0002:T222:C111"},
		{Draft{WorkspaceID: "T111", ClientDraftID: "C111", LastUpdatedTS: 1710000000}, "draft:1710000000:T111:C111", "draft:171:T111:C111"},
		{Draft{ID: "D", LastUpdated: 100}, "draft:100:D", "draft:1:D"},
		{Draft{ID: "D"}, "draft:D", "draft:D"},
	} {
		current, legacy := draftTimestamps(tc.draft)
		require.Equal(t, tc.current, current)
		require.Equal(t, tc.legacy, legacy)
	}
}

func TestIngestDesktopState(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "storage"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Local Storage", "leveldb"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.leveldb"), 0o750))

	rootStatePath := filepath.Join(root, "storage", "root-state.json")
	rootStateData, err := os.ReadFile(filepath.Join("..", "..", "testdata", "desktop", "root-state.json"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(rootStatePath, rootStateData, 0o600))

	localDB, err := leveldb.OpenFile(filepath.Join(root, "Local Storage", "leveldb"), nil)
	require.NoError(t, err)
	require.NoError(t, localDB.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111","token":"xoxc-secret"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C111"}],"ops":[{"insert":"draft body"}],"last_updated_ts":1710000000}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::recentlyJoinedChannels"), []byte(`{"C222":{}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::customStatus"), []byte(`{"status-1":{"id":"status-1","user_id":"U111","text":"Travel","emoji":":airplane:","is_active":true,"date_created":10}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::persistedApiCalls"), []byte(`{"mark-1":{"method":"conversations.mark","persistKey":"mark-1","reason":"viewed","args":{"channel":"C333","ts":"1710000003.000400"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::expandables"), []byte(`{"attach_text_1710000003.000400Channel":true}`), nil))
	require.NoError(t, localDB.Close())

	indexDB, err := leveldb.OpenFile(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.leveldb"), &opt.Options{Comparer: indexedDBComparer{}})
	require.NoError(t, err)
	require.NoError(t, indexDB.Put([]byte("https_app.slack.com_0@1#objectStore-T111-U111"), []byte("A"), nil))
	require.NoError(t, indexDB.Close())

	st := admissionStore(t)
	require.NoError(t, st.UpsertMessage(context.Background(), store.Message{
		ChannelID: "C111", TS: "draft:171:T111:draft-1", WorkspaceID: "T111",
		Text: "legacy draft", NormalizedText: "legacy draft", Subtype: "desktop_draft",
		SourceRank: 3, SourceName: draftSourceName, RawJSON: "{}", UpdatedAt: time.Now().UTC(),
	}, nil))

	snapshotParent := withSnapshotTempParent(t)
	source, err := Ingest(context.Background(), st, root, IngestOptions{})
	require.NoError(t, err)
	require.True(t, source.Available)
	require.Empty(t, source.Snapshot)
	requireEmptyDir(t, snapshotParent)
	require.Equal(t, 1, source.Local.DraftCount)
	require.Len(t, source.IndexedDB.ObjectStores, 1)

	status, err := st.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 1, status.Users)
	require.Equal(t, 1, status.Messages)
	rows, err := st.QueryReadOnly(context.Background(), `select ts from messages`)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"ts": "draft:1710000000:T111:draft-1"}}, rows)

	channels, err := st.Channels(context.Background(), "", "", 10)
	require.NoError(t, err)
	require.Len(t, channels, 3)

	users, err := st.Users(context.Background(), "", "", 10)
	require.NoError(t, err)
	require.Len(t, users, 1)
	require.Equal(t, "desktop_local_user | :airplane: Travel", users[0].Title)

	readTS, err := st.GetSyncState(context.Background(), sourceName, "read_marker_v1", `["T111","C333"]`)
	require.NoError(t, err)
	require.Equal(t, "1710000003.000400", readTS)
	legacyMarkers, err := st.QueryReadOnly(context.Background(), "select * from sync_state where source_name='desktop' and entity_type='read_marker'")
	require.NoError(t, err)
	require.Empty(t, legacyMarkers)

	expandableCount, err := st.GetSyncState(context.Background(), sourceName, "expandables", "T111:U111")
	require.NoError(t, err)
	require.Equal(t, "1", expandableCount)
}

func TestIngestDesktopStateRespectsWorkspaceFilter(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "storage"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Local Storage", "leveldb"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "storage", "root-state.json"), []byte(`{"appTeams":{"T111":{},"T222":{}}}`), 0o600))

	localDB, err := leveldb.OpenFile(filepath.Join(root, "Local Storage", "leveldb"), nil)
	require.NoError(t, err)
	require.NoError(t, localDB.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111"},"T222":{"id":"T222","name":"Team Two","domain":"team-two","user_id":"U222"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C000000111"}],"ops":[{"insert":"wrong workspace"}],"last_updated_ts":1710000001.000200}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T222::U222::drafts"), []byte(`{"unifiedDrafts":{"draft-2":{"id":"draft-2","client_draft_id":"draft-2","destinations":[{"channel_id":"C000000222"}],"ops":[{"insert":"kept draft"}],"last_updated_ts":1710000002.000200},"draft-3":{"id":"draft-3","client_draft_id":"draft-3","destinations":[{"channel_id":"C000000223"}],"ops":[{"insert":"excluded draft"}],"last_updated_ts":1710000003.000200}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::recentlyJoinedChannels"), []byte(`{"C000000111":{}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T222::U222::recentlyJoinedChannels"), []byte(`{"C000000222":{},"C000000223":{}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::customStatus"), []byte(`{"status-1":{"id":"status-1","user_id":"U111","text":"Wrong workspace","is_active":true,"date_created":10}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T222::U222::customStatus"), []byte(`{"status-2":{"id":"status-2","user_id":"U222","text":"Kept workspace","is_active":true,"date_created":10}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T222::U222::persistedApiCalls"), []byte(`{"mark-1":{"method":"conversations.mark","persistKey":"mark-1","reason":"viewed","args":{"channel":"C000000222","ts":"1710000002.000300"}},"mark-2":{"method":"conversations.mark","persistKey":"mark-2","reason":"viewed","args":{"channel":"C000000223","ts":"1710000003.000300"}}}`), nil))
	require.NoError(t, localDB.Close())

	st := admissionStore(t)

	source, err := Ingest(context.Background(), st, root, IngestOptions{WorkspaceID: "T222"})
	require.NoError(t, err)
	require.Equal(t, []string{"T222"}, source.Summary.AppTeamsKeys)

	status, err := st.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 1, status.Users)
	require.Equal(t, 2, status.Messages)

	channels, err := st.Channels(context.Background(), "T222", "", 10)
	require.NoError(t, err)
	require.Len(t, channels, 2)

	channels, err = st.Channels(context.Background(), "T111", "", 10)
	require.NoError(t, err)
	require.Empty(t, channels)

	messages, err := st.Messages(context.Background(), "", "", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	for _, message := range messages {
		require.Equal(t, "T222", message.WorkspaceID)
	}

	readTS, err := st.GetSyncState(context.Background(), sourceName, "read_marker_v1", `["T222","C000000222"]`)
	require.NoError(t, err)
	require.Equal(t, "1710000002.000300", readTS)
	legacyMarkers, err := st.QueryReadOnly(context.Background(), "select * from sync_state where source_name='desktop' and entity_type='read_marker'")
	require.NoError(t, err)
	require.Empty(t, legacyMarkers)
	appTeams, err := st.GetSyncState(context.Background(), sourceName, "root_state", "app_teams")
	require.NoError(t, err)
	require.Equal(t, "T222", appTeams)
	_, err = st.GetSyncState(context.Background(), sourceName, "custom_status", "T111:U111")
	require.Error(t, err)
}

func TestIngestDesktopStateAllowsUnknownChannelsForNameExcludes(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Local Storage", "leveldb"), 0o750))

	localDB, err := leveldb.OpenFile(filepath.Join(root, "Local Storage", "leveldb"), nil)
	require.NoError(t, err)
	require.NoError(t, localDB.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C111"}],"ops":[{"insert":"unknown channel draft"}],"last_updated_ts":1710000001.000200}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::recentlyJoinedChannels"), []byte(`{"C111":{}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::persistedApiCalls"), []byte(`{"mark-1":{"method":"conversations.mark","persistKey":"mark-1","reason":"viewed","args":{"channel":"C111","ts":"1710000001.000300"}}}`), nil))
	require.NoError(t, localDB.Close())

	st := admissionStore(t)

	source, err := Ingest(context.Background(), st, root, IngestOptions{
		ExcludeChannels: []string{"GENERAL"},
	})
	require.NoError(t, err)
	require.True(t, source.Available)

	status, err := st.Status(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 1, status.Users)
	require.Equal(t, 1, status.Channels)
	require.Equal(t, 1, status.Messages)

	_, err = st.GetSyncState(context.Background(), sourceName, "read_marker_v1", `["T111","C111"]`)
	require.NoError(t, err)
	legacyMarkers, err := st.QueryReadOnly(context.Background(), "select * from sync_state where source_name='desktop' and entity_type='read_marker'")
	require.NoError(t, err)
	require.Empty(t, legacyMarkers)
}

func TestIngestReduxStatesAllowsUnknownChannelsForNameExcludesWithWorkspaceFilter(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	filter := newIngestFilter(IngestOptions{
		WorkspaceID:     "T111",
		ExcludeChannels: []string{"general"},
	})
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T111",
		Messages: []ReduxMessage{{
			Channel: "C111",
			TS:      "1710000001.000200",
			Type:    "message",
			Text:    "metadata-less message",
		}},
	}}, time.Now().UTC(), filter))

	status, err := st.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 1, status.Messages)
}

func TestIngestDesktopDraftUsesPersistWorkspace(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Local Storage", "leveldb"), 0o750))

	localDB, err := leveldb.OpenFile(filepath.Join(root, "Local Storage", "leveldb"), nil)
	require.NoError(t, err)
	require.NoError(t, localDB.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111","token":"xoxc-secret"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T222::U222::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C111"}],"ops":[{"insert":"draft body"}],"last_updated_ts":1710000001.000200}}}`), nil))
	require.NoError(t, localDB.Close())

	st := admissionStore(t)

	_, err = Ingest(context.Background(), st, root, IngestOptions{})
	require.NoError(t, err)

	messages, err := st.Messages(context.Background(), "", "C111", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "T222", messages[0].WorkspaceID)
	require.Equal(t, "U222", messages[0].UserID)
}

func TestDiscoverEmptyPathIsUnavailable(t *testing.T) {
	source, err := Discover("")
	require.NoError(t, err)
	require.False(t, source.Available)
	require.Empty(t, source.Path)
}

func TestSnapshotPathRejectsEscapingSymlinkAndRemovesPartialSnapshot(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "storage"), 0o750))
	external := filepath.Join(t.TempDir(), "outside.json")
	require.NoError(t, os.WriteFile(external, []byte(`{"outside":true}`), 0o600))
	symlinkPath := filepath.Join(root, "storage", "root-state.json")
	if err := os.Symlink(external, symlinkPath); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}

	snapshotParent := withSnapshotTempParent(t)
	_, err := copySnapshot(root)
	require.Error(t, err)
	requireEmptyDir(t, snapshotParent)
}

func TestExtractIndexedDBStates(t *testing.T) {
	requireNode(t)

	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.leveldb"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.blob", "1", "cd"), 0o750))

	payloadPath := filepath.Join(root, "redux.bin")
	//nolint:gosec // Test builds a controlled V8 fixture with node.
	cmd := exec.Command("node", "-e", `
const fs = require("fs");
const v8 = require("v8");
const value = {
  selfTeamIds: {
    teamId: "T111",
    defaultWorkspaceId: "T111"
  },
  bootData: {
    user_id: "U111"
  },
  channels: {
    C111: { id: "C111", name: "general", is_channel: true, is_private: false, is_archived: false, is_general: true, context_team_id: "T111", topic: { value: "hello" }, purpose: { value: "world" } },
    D111: { id: "D111", user: "U222", is_im: true, is_private: true, context_team_id: "T111" }
  },
  members: {
    U111: { id: "U111", name: "vincent", team_id: "T111", real_name: "Vincent", is_bot: false, deleted: false, profile: { real_name: "Vincent", display_name: "Vin", title: "Founder" } },
    U222: { id: "U222", name: "mike", team_id: "T111", real_name: "Mike", is_bot: false, deleted: false, profile: { real_name: "Mike", display_name: "mike", title: "EA wrangler" } }
  },
  messages: {
    C111: {
      "1710000001.000200": {
        channel: "C111",
        ts: "1710000001.000200",
        type: "message",
        user: "U111",
        text: "hello <@U222|alice>",
        reply_count: 1,
        latest_reply: "1710000002.000300",
        replies: {
          "1710000002.000300": {
            user: "U111",
            thread_ts: "1710000001.000200",
            parent_user_id: "U111",
            text: "thread reply"
          }
        }
      }
    },
    D111: {
      "1710000003.000400": {
        channel: "D111",
        ts: "1710000003.000400",
        type: "message",
        user: "U222",
        text: "What's the best way to coordinate meetings?"
      }
    }
  },
  threads: {
    C111: {
      "1710000001.000200": {
        messages: [
          {
            channel: "C111",
            ts: "1710000002.000300",
            type: "message",
            user: "U111",
            thread_ts: "1710000001.000200",
            parent_user_id: "U111",
            text: "thread reply"
          }
        ]
      }
    }
  }
};
fs.writeFileSync(process.argv[1], v8.serialize(value));
`, payloadPath)
	require.NoError(t, cmd.Run())

	serialized, err := os.ReadFile(payloadPath) //nolint:gosec // Test reads the payload it just wrote to t.TempDir.
	require.NoError(t, err)
	blobPayload := append([]byte{0xff, 0x11, 0x02}, snappy.Encode(nil, serialized)...)
	require.NoError(t, os.WriteFile(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.blob", "1", "cd", "cd9a"), blobPayload, 0o600))

	states, _, err := extractIndexedDBStates(t.Context(), root)
	require.NoError(t, err)
	require.Len(t, states, 1)
	require.Equal(t, "T111", states[0].WorkspaceID)
	require.Equal(t, "U111", states[0].UserID)
	require.Len(t, states[0].Channels, 2)
	require.Len(t, states[0].Members, 2)
	require.Len(t, states[0].Messages, 3)
	require.Equal(t, "general", states[0].Channels[0].Name)
	byTS := map[string]ReduxMessage{}
	for _, message := range states[0].Messages {
		byTS[message.TS] = message
	}
	require.Equal(t, "hello <@U222|alice>", byTS["1710000001.000200"].Text)
	require.Equal(t, "1710000001.000200", byTS["1710000002.000300"].ThreadTS)
	require.Equal(t, "thread reply", byTS["1710000002.000300"].Text)
	require.Equal(t, "D111", byTS["1710000003.000400"].Channel)
}

func TestIngestReduxStatesIncludesIMs(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T111",
		UserID:      "U111",
		Channels: []ReduxChannel{{
			ID:            "D111",
			User:          "U222",
			IsIM:          true,
			IsPrivate:     true,
			ContextTeamID: "T111",
		}},
		Members: []ReduxMember{{
			ID:     "U222",
			Name:   "mike",
			TeamID: "T111",
			Profile: ReduxMemberProfile{
				RealName:    "Mike",
				DisplayName: "mike",
			},
		}},
		Messages: []ReduxMessage{{
			Channel: "D111",
			TS:      "1710000003.000400",
			Type:    "message",
			User:    "U222",
			Text:    "What's the best way to coordinate meetings?",
		}},
	}}, now, ingestFilter{}))

	channels, err := st.Channels(context.Background(), "", "", 10)
	require.NoError(t, err)
	require.Len(t, channels, 1)
	require.Equal(t, "desktop_im", channels[0].Kind)
	require.Equal(t, "mike", channels[0].Name)

	rows, err := st.SearchMessages(ctx, store.SearchOptions{Query: "What's the best way", Mode: store.SearchModeAuto, Limit: 10})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "D111", rows[0].ChannelID)
	require.Equal(t, "mike", rows[0].ChannelName)
}

func TestIngestReduxStatesRespectsWorkspaceAndChannelFilters(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	filter := newIngestFilter(IngestOptions{
		WorkspaceID:     "T111",
		ExcludeChannels: []string{"#EXCLUDED"},
	})
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{
		{
			WorkspaceID: "T111",
			UserID:      "U111",
			Channels: []ReduxChannel{
				{ID: "C111", Name: "kept", IsChannel: true, ContextTeamID: "T111"},
				{ID: "C222", Name: "excluded", IsChannel: true, ContextTeamID: "T111"},
			},
			Members: []ReduxMember{
				{ID: "U111", Name: "alice", TeamID: "T111"},
			},
			Messages: []ReduxMessage{
				{Channel: "C111", TS: "1710000001.000200", Type: "message", User: "U111", Text: "kept message"},
				{Channel: "C222", TS: "1710000002.000200", Type: "message", User: "U111", Text: "excluded message"},
			},
		},
		{
			WorkspaceID: "T222",
			UserID:      "U222",
			Channels: []ReduxChannel{
				{ID: "C333", Name: "wrong-workspace", IsChannel: true, ContextTeamID: "T222"},
			},
			Members: []ReduxMember{
				{ID: "U222", Name: "bob", TeamID: "T222"},
			},
			Messages: []ReduxMessage{
				{Channel: "C333", TS: "1710000003.000200", Type: "message", User: "U222", Text: "wrong workspace"},
			},
		},
		{
			WorkspaceID: "T222",
			UserID:      "U555",
			Channels: []ReduxChannel{
				{ID: "C555", Name: "cross-context", IsChannel: true, ContextTeamID: "T111"},
			},
			Members: []ReduxMember{
				{ID: "U555", Name: "cross-user", TeamID: "T111"},
				{ID: "U_EXTERNAL", Name: "external-user", TeamID: "T_EXTERNAL"},
			},
			Messages: []ReduxMessage{
				{Channel: "C555", TS: "1710000005.000200", Type: "message", User: "U555", Text: "cross workspace message"},
				{Channel: "C555", TS: "1710000006.000200", Type: "message", User: "U_EXTERNAL", Text: "external user message"},
			},
		},
	}, now, filter))

	status, err := st.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 2, status.Channels)
	require.Equal(t, 3, status.Users)
	require.Equal(t, 3, status.Messages)

	messages, err := st.Messages(ctx, "", "", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 3)
	byChannel := map[string]store.MessageRow{}
	for _, message := range messages {
		byChannel[message.ChannelID+":"+message.TS] = message
	}
	require.Equal(t, "T111", byChannel["C111:1710000001.000200"].WorkspaceID)
	require.Equal(t, "kept message", byChannel["C111:1710000001.000200"].Text)
	require.Equal(t, "T111", byChannel["C555:1710000005.000200"].WorkspaceID)
	require.Equal(t, "cross workspace message", byChannel["C555:1710000005.000200"].Text)
	require.Equal(t, "T111", byChannel["C555:1710000006.000200"].WorkspaceID)
	require.Equal(t, "external user message", byChannel["C555:1710000006.000200"].Text)

	users, err := st.Users(ctx, "", "external-user", 10)
	require.NoError(t, err)
	require.Len(t, users, 1)
	require.Equal(t, "T_EXTERNAL", users[0].WorkspaceID)

	channels, err := st.Channels(ctx, "", "", 10)
	require.NoError(t, err)
	require.Len(t, channels, 2)
}

func TestIngestReduxStatesUsesGlobalChannelWorkspaceForMetadataLessMessages(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	states := []ReduxDecodedState{
		{
			WorkspaceID: "T222",
			Channels: []ReduxChannel{{
				ID:            "C999",
				Name:          "connect",
				IsChannel:     true,
				ContextTeamID: "T222",
			}},
		},
		{
			WorkspaceID: "T111",
			Messages: []ReduxMessage{{
				Channel: "C999",
				TS:      "1710000009.000200",
				Type:    "message",
				User:    "U111",
				Text:    "metadata in another state",
			}},
		},
	}
	require.NoError(t, ingestReduxStates(ctx, st, states, now, ingestFilter{}))

	messages, err := st.Messages(ctx, "", "C999", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "T222", messages[0].WorkspaceID)

	filtered := admissionStore(t)
	filter := newIngestFilter(IngestOptions{WorkspaceID: "T111"})
	require.NoError(t, ingestReduxStates(ctx, filtered, states, now, filter))
	status, err := filtered.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, 0, status.Messages)
}

func TestIngestReduxStatesUsesStateWorkspaceForEnterpriseContext(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	state := ReduxDecodedState{
		WorkspaceID: "T111",
		Channels: []ReduxChannel{{
			ID:            "C111",
			Name:          "grid-channel",
			IsChannel:     true,
			ContextTeamID: "E111",
		}},
		Messages: []ReduxMessage{{
			Channel: "C111",
			TS:      "1710000001.000200",
			Type:    "message",
			Text:    "enterprise context message",
		}},
	}
	filter := newIngestFilter(IngestOptions{WorkspaceID: "T111"})
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{state}, now, filter))

	messages, err := st.Messages(ctx, "", "C111", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "T111", messages[0].WorkspaceID)

	hints := channelNamesByWorkspaceID([]ReduxDecodedState{state})
	require.Equal(t, []string{"grid-channel"}, hints.get("T111", "C111"))
	require.Empty(t, hints.get("E111", "C111"))
}

func TestIngestReduxStatesUsesMatchingStateWorkspaceForConflictedChannel(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{
		{
			WorkspaceID: "T222",
			Channels: []ReduxChannel{{
				ID:            "C999",
				Name:          "connect",
				IsChannel:     true,
				ContextTeamID: "T222",
			}},
		},
		{
			WorkspaceID: "T333",
			Channels: []ReduxChannel{{
				ID:            "C999",
				Name:          "connect",
				IsChannel:     true,
				ContextTeamID: "T333",
			}},
		},
		{
			WorkspaceID: "T222",
			Messages: []ReduxMessage{{
				Channel: "C999",
				TS:      "1710000008.000200",
				Type:    "message",
				User:    "U222",
				Text:    "matching conflicted workspace",
			}},
		},
		{
			WorkspaceID: "T111",
			Messages: []ReduxMessage{{
				Channel: "C999",
				TS:      "1710000009.000200",
				Type:    "message",
				User:    "U111",
				Text:    "conflicted workspace",
			}},
		},
	}, now, ingestFilter{}))

	status, err := st.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, status.Messages)
	messages, err := st.Messages(ctx, "", "C999", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "T222", messages[0].WorkspaceID)
	require.Equal(t, "matching conflicted workspace", messages[0].Text)
}

func TestResolveChannelWorkspaceUsesContextCandidates(t *testing.T) {
	candidates := channelWorkspaceCandidates([]ReduxDecodedState{
		{
			WorkspaceID: "T222",
			Channels: []ReduxChannel{{
				ID:            "C111",
				ContextTeamID: "T111",
			}},
		},
		{
			WorkspaceID: "T333",
			Channels: []ReduxChannel{{
				ID:            "C222",
				ContextTeamID: "T333",
			}},
		},
		{
			WorkspaceID: "T444",
			Channels: []ReduxChannel{{
				ID:            "C222",
				ContextTeamID: "T444",
			}},
		},
	})

	workspaceID, ok := resolveChannelWorkspace("C111", "T222", candidates)
	require.True(t, ok)
	require.Equal(t, "T111", workspaceID)

	workspaceID, ok = resolveChannelWorkspace("C222", "T333", candidates)
	require.True(t, ok)
	require.Equal(t, "T333", workspaceID)

	_, ok = resolveChannelWorkspace("C222", "T111", candidates)
	require.False(t, ok)

	workspaceID, ok = resolveChannelWorkspace("C333", "T555", candidates)
	require.True(t, ok)
	require.Equal(t, "T555", workspaceID)
}

func TestChannelNameHintsAreWorkspaceQualifiedAndDerived(t *testing.T) {
	hints := channelNamesByWorkspaceID([]ReduxDecodedState{
		{
			WorkspaceID: "T111",
			Channels: []ReduxChannel{{
				ID:            "D111",
				User:          "U111",
				IsIM:          true,
				ContextTeamID: "T111",
			}},
			Members: []ReduxMember{{
				ID:     "U111",
				Name:   "alice",
				TeamID: "T111",
			}},
		},
		{
			WorkspaceID: "T222",
			Channels: []ReduxChannel{{
				ID:            "D111",
				Name:          "ops",
				IsChannel:     true,
				ContextTeamID: "T222",
			}},
		},
		{
			WorkspaceID: "T333",
			Channels: []ReduxChannel{{
				ID:            "G111",
				Name:          "mpdm-alice--bob-1",
				IsMPIM:        true,
				Members:       []string{"U2", "U1"},
				ContextTeamID: "T333",
			}},
			Members: []ReduxMember{
				{ID: "U1", Name: "alice", TeamID: "T333"},
				{ID: "U2", Name: "bob", TeamID: "T333"},
			},
		},
		{
			WorkspaceID: "T444",
			Channels: []ReduxChannel{{
				ID:            "G222",
				Name:          "mpdm-alice--unknown-1",
				IsMPIM:        true,
				Members:       []string{"U1", "U_MISSING"},
				ContextTeamID: "T444",
			}},
			Members: []ReduxMember{
				{ID: "U1", Name: "alice", TeamID: "T444"},
			},
		},
		{
			WorkspaceID: "T666",
			Channels: []ReduxChannel{{
				ID:            "C777",
				Name:          "ops",
				IsChannel:     true,
				ContextTeamID: "T666",
			}},
		},
		{
			WorkspaceID: "T666",
			Channels: []ReduxChannel{{
				ID:            "C777",
				Name:          "ops-archive",
				IsChannel:     true,
				ContextTeamID: "T666",
			}},
		},
	})

	require.Equal(t, []string{"alice"}, hints.get("T111", "D111"))
	require.Equal(t, []string{"ops"}, hints.get("T222", "D111"))
	require.Equal(t, []string{"mpdm-alice--bob-1", "alice,bob", "alice, bob"}, hints.get("T333", "G111"))
	require.Empty(t, hints.get("T444", "G222"))
	require.Equal(t, []string{"ops", "ops-archive"}, hints.get("T666", "C777"))

	filter := newIngestFilter(IngestOptions{ExcludeChannels: []string{"#ALICE"}})
	require.False(t, filter.allowChannelNames("T111", "D111", hints.get("T111", "D111")))
	require.True(t, filter.allowChannelNames("T222", "D111", hints.get("T222", "D111")))

	filter = newIngestFilter(IngestOptions{ExcludeChannels: []string{"alice,bob"}})
	require.False(t, filter.allowChannelNames("T333", "G111", hints.get("T333", "G111")))

	for _, selector := range []string{"C000000223", "c000000223", "id:C000000223", " ID: #C000000223 "} {
		filter := newIngestFilter(IngestOptions{ExcludeChannels: []string{selector}})
		require.True(t, filter.allowChannelNames("T555", "C000000222", nil), selector)
		require.True(t, filter.allowChannelNames("T555", "C000000222", []string{"kept"}), selector)
		require.False(t, filter.allowChannelNames("T555", "C000000223", nil), selector)
		require.False(t, filter.allowChannelNames("T555", "C000000223", []string{"excluded"}), selector)
	}
	for _, selector := range []string{"c2", "C123", "DEV2"} {
		filter := newIngestFilter(IngestOptions{ExcludeChannels: []string{selector}})
		require.True(t, filter.allowChannelNames("T555", "C999", nil))
		require.True(t, filter.allowChannelNames("T555", "C999", []string{"kept"}))
		require.False(t, filter.allowChannelNames("T555", "C999", []string{selector}))
	}
}

func TestIngestReduxStatesSkipsDuplicateDesktopUsers(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, st.UpsertUser(ctx, store.User{ID: "USLACKBOT", WorkspaceID: "T1", Name: "slackbot", RawJSON: "{}", UpdatedAt: now}))
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T2",
		UserID:      "U2",
		Members: []ReduxMember{{
			ID:   "USLACKBOT",
			Name: "slackbot",
			Profile: ReduxMemberProfile{
				DisplayName: "Slackbot",
			},
		}},
	}}, now, ingestFilter{}))
}

func TestIngestReduxStatesDoesNotPromoteMemberTeamWorkspaces(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T1",
		UserID:      "U1",
		Members: []ReduxMember{{
			ID:     "U_EXTERNAL",
			Name:   "external-user",
			TeamID: "T_EXTERNAL",
		}},
	}}, now, ingestFilter{}))

	status, err := st.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, status.Workspaces)
	require.Equal(t, 1, status.Users)
}

func TestIngestReduxStatesSkipsDuplicateDesktopMessages(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, st.UpsertMessage(ctx, store.Message{
		ChannelID:      "C1",
		TS:             "1710000003.000400",
		WorkspaceID:    "T1",
		Text:           "already imported",
		NormalizedText: "already imported",
		SourceRank:     3,
		SourceName:     "desktop-indexeddb",
		RawJSON:        "{}",
		UpdatedAt:      now,
	}, nil))
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T2",
		UserID:      "U2",
		Messages: []ReduxMessage{{
			Channel: "C1",
			TS:      "1710000003.000400",
			Type:    "message",
			User:    "U2",
			Text:    "same slack-connect message",
		}},
	}}, now, ingestFilter{}))
}

func TestIngestReduxStatesSkipsDuplicateDesktopChannels(t *testing.T) {
	st := admissionStore(t)

	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, st.UpsertChannel(ctx, store.Channel{ID: "C1", WorkspaceID: "T1", Name: "general", Kind: "public_channel", RawJSON: "{}", UpdatedAt: now}))
	require.NoError(t, ingestReduxStates(ctx, st, []ReduxDecodedState{{
		WorkspaceID: "T2",
		UserID:      "U2",
		Channels: []ReduxChannel{{
			ID:            "C1",
			Name:          "general",
			IsChannel:     true,
			ContextTeamID: "T2",
		}},
		Messages: []ReduxMessage{{
			Channel: "C1",
			TS:      "1710000003.000400",
			Type:    "message",
			User:    "U2",
			Text:    "same channel unique message",
		}},
	}}, now, ingestFilter{}))

	messages, err := st.Messages(ctx, "", "C1", "", 10)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "T2", messages[0].WorkspaceID)
	require.Equal(t, "same channel unique message", messages[0].Text)
}

func TestNormalizeReduxMessageIncludesBlocksAndAttachments(t *testing.T) {
	normalized := normalizeReduxMessage(ReduxMessage{
		Channel: "C111",
		TS:      "1710000001.000200",
		Type:    "message",
		Blocks: []any{
			map[string]any{
				"type": "section",
				"text": map[string]any{"type": "mrkdwn", "text": "block body <@U123|ada>"},
			},
		},
		Attachments: []any{
			map[string]any{
				"fallback": "attachment fallback",
				"fields": []any{
					map[string]any{"title": "impact", "value": "customer visible"},
				},
			},
		},
	})

	require.Equal(t, "attachment fallback impact customer visible block body @ada", normalized)
}

func TestInspectIncludesSnapshotDerivedDesktopSummaries(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "storage"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "Local Storage", "leveldb"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.leveldb"), 0o750))

	rootStateData, err := os.ReadFile(filepath.Join("..", "..", "testdata", "desktop", "root-state.json"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "storage", "root-state.json"), rootStateData, 0o600))

	localDB, err := leveldb.OpenFile(filepath.Join(root, "Local Storage", "leveldb"), nil)
	require.NoError(t, err)
	require.NoError(t, localDB.Put([]byte("_https://app.slack.comlocalConfig_v2"), []byte(`{"teams":{"T111":{"id":"T111","name":"Team One","domain":"team-one","user_id":"U111"}}}`), nil))
	require.NoError(t, localDB.Put([]byte("_https://app.slack.compersist-v1::T111::U111::drafts"), []byte(`{"unifiedDrafts":{"draft-1":{"id":"draft-1","client_draft_id":"draft-1","destinations":[{"channel_id":"C111"}],"ops":[{"insert":"draft body"}],"last_updated_ts":1710000001.000200}}}`), nil))
	require.NoError(t, localDB.Close())

	indexDB, err := leveldb.OpenFile(filepath.Join(root, "IndexedDB", "https_app.slack.com_0.indexeddb.leveldb"), &opt.Options{Comparer: indexedDBComparer{}})
	require.NoError(t, err)
	require.NoError(t, indexDB.Put([]byte("https_app.slack.com_0@1#objectStore-T111-U111"), []byte("A"), nil))
	require.NoError(t, indexDB.Close())

	source, err := Inspect(context.Background(), root)
	require.NoError(t, err)
	require.True(t, source.Available)
	require.Equal(t, 1, source.Local.WorkspaceCount)
	require.Equal(t, 1, source.Local.DraftCount)
	require.Len(t, source.IndexedDB.ObjectStores, 1)
}

func withSnapshotTempParent(t *testing.T) string {
	t.Helper()
	parent := t.TempDir()
	previous := makeSnapshotTempDir
	makeSnapshotTempDir = func(_ string, pattern string) (string, error) {
		return os.MkdirTemp(parent, pattern)
	}
	t.Cleanup(func() {
		makeSnapshotTempDir = previous
	})
	return parent
}

func requireEmptyDir(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestDesktopReadMarkerIdentity(t *testing.T) {
	for _, mode := range []string{"default", "include", "exclude", "legacy-and-replay", "users", "calls", "escaped-tuples", "purge"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			st := admissionStore(t)
			call := func(channel, ts string) map[string]any {
				return map[string]any{"method": "conversations.mark", "args": map[string]any{"channel": channel, "ts": ts}}
			}
			put := func(workspace, user string, calls map[string]any) {
				db, err := leveldb.OpenFile(filepath.Join(root, localStorageDir), nil)
				require.NoError(t, err)
				body, err := json.Marshal(calls)
				require.NoError(t, err)
				require.NoError(t, db.Put([]byte("_https://app.slack.compersist-v1::"+workspace+"::"+user+"::persistedApiCalls"), body, nil))
				require.NoError(t, db.Close())
			}
			rows := func(entityType string) []map[string]any {
				out, err := st.QueryReadOnly(ctx, "select * from sync_state where source_name='desktop' and entity_type='"+entityType+"' order by entity_id")
				require.NoError(t, err)
				return out
			}
			put("T1", "U1", map[string]any{"one": call("CSHARED", "100")})
			expected := map[string]string{"[\"T1\",\"CSHARED\"]": "100"}
			opts := IngestOptions{}
			wantCount := 1
			switch mode {
			case "default", "include", "exclude":
				put("T2", "U2", map[string]any{"two": call("CSHARED", "200")})
				expected["[\"T2\",\"CSHARED\"]"] = "200"
				wantCount = 2
				if mode == "include" {
					opts.DMPolicy = admission.Include
				}
				if mode == "exclude" {
					opts.DMPolicy = admission.Exclude
					for _, workspace := range []string{"T1", "T2"} {
						state := admissionState("CSHARED", map[string]any{"is_channel": true, "context_team_id": workspace})
						state["selfTeamIds"] = map[string]any{"teamId": workspace}
						state["messages"] = map[string]any{}
						writeAdmissionBlob(t, root, workspace, state)
					}
				}
			case "legacy-and-replay":
				require.NoError(t, st.SetSyncState(ctx, sourceName, "read_marker", "CSHARED", "legacy-channel"))
				require.NoError(t, st.SetSyncState(ctx, sourceName, "read_marker", "[\"T1\",\"CSHARED\"]", "legacy-json-looking-channel"))
				require.NoError(t, st.SetSyncState(ctx, sourceName, "read_marker_v1", "[\"T2\",\"CSHARED\"]", "other-workspace"))
				expected["[\"T2\",\"CSHARED\"]"] = "other-workspace"
			case "users":
				put("T1", "U2", map[string]any{"two": call("CSHARED", "2")})
				parsed, err := ParseLocalStorage(filepath.Join(root, localStorageDir))
				require.NoError(t, err)
				require.Len(t, parsed.ReadMarkers, 2)
				// Distinct LevelDB keys establish this order; calls within one
				// decoded map still have no prescribed winner.
				require.Equal(t, "U1", parsed.ReadMarkers[0].UserID)
				require.Equal(t, "U2", parsed.ReadMarkers[1].UserID)
				expected["[\"T1\",\"CSHARED\"]"] = "2"
				wantCount = 2
			case "calls":
				put("T1", "U1", map[string]any{"one": call("CSHARED", "100"), "two": call("CSHARED", "2")})
				wantCount = 2
			case "escaped-tuples":
				// These distinct tuples would collide if joined with '|'.
				put("T|A", "U1", map[string]any{"one": call("C\"x", "10")})
				put("T", "U1", map[string]any{"one": call("A|C\"x", "20")})
				expected["[\"T|A\",\"C\\\"x\"]"] = "10"
				expected["[\"T\",\"A|C\\\"x\"]"] = "20"
				wantCount = 3
			case "purge":
				require.NoError(t, st.SetSyncState(ctx, sourceName, "read_marker", "CSHARED", "legacy"))
			}
			if mode == "default" || mode == "include" || mode == "exclude" {
				scoped := opts
				scoped.WorkspaceID = "T1"
				first, err := Ingest(ctx, st, root, scoped)
				require.NoError(t, err)
				require.Equal(t, 1, first.Local.ReadMarkerCount)
				firstRows := rows("read_marker_v1")
				require.Len(t, firstRows, 1)
				require.Equal(t, "[\"T1\",\"CSHARED\"]", firstRows[0]["entity_id"])
				require.Equal(t, "100", firstRows[0]["value"])
				scoped.WorkspaceID = "T2"
				second, err := Ingest(ctx, st, root, scoped)
				require.NoError(t, err)
				require.Equal(t, 1, second.Local.ReadMarkerCount)
				secondRows := rows("read_marker_v1")
				require.Len(t, secondRows, 2)
				require.Contains(t, secondRows, firstRows[0], "T2 intake preserves the complete T1 checkpoint row")
				secondTS, err := st.GetSyncState(ctx, sourceName, "read_marker_v1", "[\"T2\",\"CSHARED\"]")
				require.NoError(t, err)
				require.Equal(t, "200", secondTS)
			}
			legacy := rows("read_marker")
			source, err := Ingest(ctx, st, root, opts)
			require.NoError(t, err)
			require.Equal(t, wantCount, source.Local.ReadMarkerCount)
			require.Equal(t, legacy, rows("read_marker"), "legacy rows, including timestamps, are historical evidence")
			if mode == "legacy-and-replay" {
				put("T1", "U1", map[string]any{"one": call("CSHARED", "1")})
				_, err := Ingest(ctx, st, root, opts)
				require.NoError(t, err)
				expected["[\"T1\",\"CSHARED\"]"] = "1"
				require.Equal(t, legacy, rows("read_marker"))
			}
			actual := rows("read_marker_v1")
			require.Len(t, actual, len(expected))
			for _, row := range actual {
				key := row["entity_id"].(string)
				require.Contains(t, expected, key)
				if mode == "calls" {
					require.Contains(t, []string{"100", "2"}, row["value"], "map iteration is not a maximum-timestamp reduction")
				} else {
					require.Equal(t, expected[key], row["value"], key)
				}
			}
			if mode == "purge" {
				require.NoError(t, st.UpsertMessage(ctx, store.Message{WorkspaceID: "T1", ChannelID: "CSHARED", TS: "1", Text: "purged", SourceName: indexedDBSourceName, SourceRank: 3, RawJSON: "{}", UpdatedAt: time.Unix(1, 0)}, nil))
				report, err := st.PurgeMessages(ctx, store.PurgeOptions{Before: time.Unix(2, 0), Delete: true, RequireNoMedia: true})
				require.NoError(t, err)
				require.Equal(t, int64(1), report.Messages)
				require.Equal(t, legacy, rows("read_marker"))
				require.Equal(t, actual, rows("read_marker_v1"))
			}
		})
	}
}
