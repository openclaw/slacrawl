package importer

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/stretchr/testify/require"
)

func TestExportZIPMode(t *testing.T) {
	zipPath := writeFixtureZIP(t, fullFixtureFiles())
	ex := openTestExport(t, zipPath)

	users, err := ex.Users()
	require.NoError(t, err)
	require.Len(t, users, 2)
	require.Equal(t, "U1", users[0].ID)

	plan, err := ex.Prepare("T1", admission.Default)
	require.NoError(t, err)
	var kinds []string
	for _, ch := range plan.Channels() {
		kinds = append(kinds, ch.Kind)
	}
	require.Equal(t, []string{"public", "public", "private", "im", "mpim"}, kinds)

	messages, iterErr := collectMessages(ex, "general")
	require.NoError(t, iterErr)
	require.Len(t, messages, 3)
	require.Equal(t, "2026-01-01", messages[0].Date)
	require.Equal(t, "2026-01-02", messages[2].Date)

	text, ok := messages[0].Raw["text"].(string)
	require.True(t, ok)
	require.Contains(t, text, "<@U2|bob>")
	require.Contains(t, text, "<#C2|random>")

	edited, ok := messages[1].Raw["edited"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "1735689900.000010", edited["ts"])

	_, ok = messages[2].Raw["deleted_ts"]
	require.True(t, ok)
}

func TestExportDirectoryModeWithMissingOptionalFiles(t *testing.T) {
	dir := writeFixtureDir(t, minimalFixtureFiles())
	ex := openTestExport(t, dir)

	plan, err := ex.Prepare("T1", admission.Default)
	require.NoError(t, err)
	var kinds []string
	for _, ch := range plan.Channels() {
		kinds = append(kinds, ch.Kind)
	}
	require.Equal(t, []string{"public", "public"}, kinds)

	messages, iterErr := collectMessages(ex, "general")
	require.NoError(t, iterErr)
	require.Len(t, messages, 3)
}

func TestMalformedJSON(t *testing.T) {
	files := fullFixtureFiles()
	files["channels.json"] = `{"broken": true`
	zipPath := writeFixtureZIP(t, files)

	ex := openTestExport(t, zipPath)

	_, err := ex.Prepare("T1", admission.Default)
	require.ErrorContains(t, err, "parse channels.json")
}

func TestMalformedMessagesJSON(t *testing.T) {
	files := minimalFixtureFiles()
	files["general/2026-01-02.json"] = `{"not":"an array"}`
	dir := writeFixtureDir(t, files)

	ex := openTestExport(t, dir)

	messages, iterErr := collectMessages(ex, "general")
	require.ErrorContains(t, iterErr, "parse messages file")
	require.Empty(t, messages)
}

func TestMissingChannelDirectoryDoesNotError(t *testing.T) {
	dir := writeFixtureDir(t, map[string]string{
		"channels.json": `[{"id":"C1","name":"does-not-exist"}]`,
	})
	ex := openTestExport(t, dir)

	messages, iterErr := collectMessages(ex, "does-not-exist")
	require.NoError(t, iterErr)
	require.Empty(t, messages)
}

func TestMessagesRejectsTraversalChannelName(t *testing.T) {
	root := t.TempDir()
	exportDir := filepath.Join(root, "export")
	require.NoError(t, os.MkdirAll(filepath.Join(root, "leak"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "leak", "2026-01-01.json"), []byte(`[{"type":"message","text":"outside","ts":"1.0"}]`), 0o600))
	require.NoError(t, os.MkdirAll(exportDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(exportDir, "channels.json"), []byte(`[{"id":"C1","name":"../leak"}]`), 0o600))

	ex := openTestExport(t, exportDir)

	messages, iterErr := collectMessages(ex, "../leak")
	require.ErrorContains(t, iterErr, "invalid channels.json name: invalid channel directory")
	require.Empty(t, messages)
}

func openTestExport(t *testing.T, path string) *Export {
	t.Helper()
	ex, err := Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ex.Close()) })
	return ex
}

func collectMessages(ex *Export, channel string) ([]MessageEnvelope, error) {
	plan, err := ex.Prepare("T1", admission.Default)
	if err != nil {
		return nil, err
	}
	if err := plan.Scan(context.Background(), func(ChannelInfo, MessageEnvelope) error { return nil }); err != nil {
		return nil, err
	}
	messages := []MessageEnvelope{}
	for index, info := range plan.Channels() {
		if info.Name != channel && info.ID != channel {
			continue
		}
		for env, err := range plan.Messages(index) {
			if err != nil {
				return messages, err
			}
			messages = append(messages, env)
		}
	}
	return messages, nil
}

func writeFixtureZIP(t *testing.T, files map[string]string) string {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range files {
		w, err := zw.Create(name)
		require.NoError(t, err)
		_, err = w.Write([]byte(content))
		require.NoError(t, err)
	}
	require.NoError(t, zw.Close())

	path := filepath.Join(t.TempDir(), "fixture.zip")
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o600))
	return path
}

func writeFixtureDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		fullPath := filepath.Join(dir, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(fullPath), 0o750))
		require.NoError(t, os.WriteFile(fullPath, []byte(content), 0o600))
	}
	return dir
}

func fullFixtureFiles() map[string]string {
	files := minimalFixtureFiles()
	files["groups.json"] = `[{"id":"G1","name":"secret","is_private":true}]`
	files["dms.json"] = `[{"id":"D1","name":"U2"}]`
	files["mpims.json"] = `[{"id":"GDM1","name":"alice-bob-group"}]`
	files["secret/2026-01-01.json"] = `[{"type":"message","user":"U1","text":"private","ts":"1735689600.000100"}]`
	files["D1/2026-01-01.json"] = `[{"type":"message","user":"U2","text":"dm","ts":"1735689600.000200"}]`
	files["GDM1/2026-01-01.json"] = `[{"type":"message","user":"U1","text":"mpim","ts":"1735689600.000300"}]`
	return files
}

func minimalFixtureFiles() map[string]string {
	return map[string]string{
		"users.json": `[
			{"id":"U1","name":"alice","real_name":"Alice Example","profile":{"display_name":"alice"}},
			{"id":"U2","name":"bob","real_name":"Bob Example","profile":{"display_name":"bob"}}
		]`,
		"channels.json": `[
			{"id":"C1","name":"general","is_private":false},
			{"id":"C2","name":"random","is_private":false}
		]`,
		"general/2026-01-01.json": strings.Join([]string{
			`[`,
			`{"type":"message","user":"U1","text":"hello <@U2|bob> in <#C2|random>","ts":"1735689600.000001","thread_ts":"1735689600.000001","reply_count":1,"latest_reply":"1735689660.000005"},`,
			`{"type":"message","user":"U2","text":"reply","ts":"1735689660.000005","thread_ts":"1735689600.000001","edited":{"user":"U2","ts":"1735689900.000010"}}`,
			`]`,
		}, "\n"),
		"general/2026-01-02.json": `[
			{"type":"message_deleted","user":"U1","text":"removed","ts":"1735776000.000002","deleted_ts":"1735777000.000001"}
		]`,
		"general/2026-01-03.json": `[]`,
		"random/2026-01-01.json": `[
			{"type":"message","user":"U1","text":"random-one","ts":"1735689601.000001"},
			{"type":"message","user":"U2","text":"random-two","ts":"1735689602.000001"}
		]`,
	}
}

func TestOpenRejectsUnknownFileType(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plain.txt")
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
	_, err := Open(path)
	require.ErrorContains(t, err, "unsupported export path")
}

func TestOpenMissingPath(t *testing.T) {
	_, err := Open(filepath.Join(t.TempDir(), "missing.zip"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestDirectoryExportRejectsEscapingSymlinks(t *testing.T) {
	for _, target := range []string{"users.json", "channels.json", "general", "general/2026-01-01.json"} {
		t.Run(target, func(t *testing.T) {
			outside := writeFixtureDir(t, minimalFixtureFiles())
			root := t.TempDir()
			if target != "channels.json" {
				require.NoError(t, os.WriteFile(filepath.Join(root, "channels.json"), []byte(`[{"id":"C1","name":"general"}]`), 0600))
			}
			link := filepath.Join(root, target)
			require.NoError(t, os.MkdirAll(filepath.Dir(link), 0o750))
			require.NoError(t, os.Symlink(filepath.Join(outside, target), link))
			ex := openTestExport(t, root)
			var err error
			switch target {
			case "users.json":
				_, err = ex.Users()
			case "channels.json":
				_, err = ex.Prepare("T1", admission.Default)
			default:
				var messages []MessageEnvelope
				messages, err = collectMessages(ex, "general")
				require.Empty(t, messages)
			}
			require.Error(t, err)
		})
	}
}

func TestDirectoryExportAllowsContainedSymlinksAndLinkedRoot(t *testing.T) {
	root := writeFixtureDir(t, map[string]string{
		"channels.json":        `[{"id":"C1","name":"general"}]`,
		"data/2026-01-01.json": `[{"text":"inside","ts":"1.0"}]`,
	})
	require.NoError(t, os.Symlink("data", filepath.Join(root, "general")))
	linkedRoot := filepath.Join(t.TempDir(), "export")
	require.NoError(t, os.Symlink(root, linkedRoot))
	ex := openTestExport(t, linkedRoot)
	messages, err := collectMessages(ex, "general")
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "inside", messages[0].Raw["text"])
}
