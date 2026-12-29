package share

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openclaw/slacrawl/internal/store"
)

func TestMediaMetadataMissing(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "archive.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ctx := t.Context()
	for i, path := range []any{"a", "a", nil, "b", "c \"&雪", " spaced "} {
		_, err := s.DB().ExecContext(ctx, `insert into message_files
(workspace_id, channel_id, ts, file_id, media_path, raw_json, updated_at)
values ('T1','C1','1',?,?,'{}','')`, i, path)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		paths   []string
		missing bool
	}{
		{nil, false},
		{[]string{"outside", "media/ ", "media/"}, false},
		{[]string{"media/a"}, false},
		{[]string{"media/missing"}, true},
		{[]string{"media/a", "media/a"}, false},
		{[]string{"media/a\x00b", "media/b"}, true},
		{[]string{"media/b", "media/a", "media/b", "media/c \"&雪", "media/ spaced "}, false},
		{[]string{"media/A", "media/b"}, true},
		{[]string{"media/a", "media/a", "media/spaced"}, true},
		{[]string{"media/b", "outside", "media/missing"}, true},
	} {
		manifest := &MediaManifest{}
		for _, path := range tc.paths {
			manifest.Items = append(manifest.Items, MediaFileManifest{Path: path})
		}
		got, err := mediaMetadataMissing(ctx, s.DB(), manifest)
		require.NoError(t, err)
		require.Equal(t, tc.missing, got, "paths %q", tc.paths)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = mediaMetadataMissing(cancelled, s.DB(), &MediaManifest{Items: []MediaFileManifest{{Path: "media/a"}, {Path: "media/b"}}})
	require.ErrorIs(t, err, context.Canceled)
}

func BenchmarkImportCurrentMedia(b *testing.B) {
	for _, tc := range []struct{ rows, files, stride int }{
		{8192, 2, 1},
		{4096, 128, 32},
		{8192, 128, 64},
	} {
		b.Run(fmt.Sprintf("rows=%d/files=%d", tc.rows, tc.files), func(b *testing.B) {
			ctx := b.Context()
			dir := b.TempDir()
			s, err := store.Open(filepath.Join(dir, "archive.db"))
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, s.Close()) })
			opts := Options{RepoPath: filepath.Join(dir, "share"), CacheDir: filepath.Join(dir, "cache"), IncludeMedia: true}
			files := tc.files
			_, err = s.DB().ExecContext(ctx, `with recursive ids(n) as (
  values(1) union all select n+1 from ids where n < ?
) insert into message_files (workspace_id, channel_id, ts, file_id, media_path, raw_json, updated_at)
select 'T1', 'C1', n, n, case when n % ? = 0 and n <= ? then printf('files/%d.txt', n) end, '{}', '' from ids`, tc.rows, tc.stride, tc.stride*files)
			require.NoError(b, err)
			manifest := Manifest{Version: 1, GeneratedAt: time.Unix(100, 0).UTC(), Media: &MediaManifest{Files: files}}
			for _, root := range []string{opts.RepoPath, opts.CacheDir} {
				require.NoError(b, os.MkdirAll(filepath.Join(root, "media", "files"), 0o750))
			}
			for i := tc.stride; i <= tc.stride*files; i += tc.stride {
				path := fmt.Sprintf("media/files/%d.txt", i)
				body := []byte(path)
				for _, root := range []string{opts.RepoPath, opts.CacheDir} {
					require.NoError(b, os.WriteFile(filepath.Join(root, path), body, 0o600))
				}
				manifest.Media.Items = append(manifest.Media.Items, MediaFileManifest{
					Path: path, Size: int64(len(body)), SHA256: fmt.Sprintf("%x", sha256.Sum256(body)),
				})
			}
			data, err := json.Marshal(manifest)
			require.NoError(b, err)
			require.NoError(b, os.WriteFile(filepath.Join(opts.RepoPath, ManifestName), data, 0o600))
			require.NoError(b, MarkImported(ctx, s, manifest))
			b.ReportAllocs()
			for b.Loop() {
				got, changed, err := ImportIfChanged(ctx, s, opts)
				if err != nil || changed || got.Media == nil || len(got.Media.Items) != files {
					b.Fatalf("unexpected import: changed=%v err=%v", changed, err)
				}
			}
		})
	}
}
