package share

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/openclaw/slacrawl/internal/media"
)

func exportMediaLocked(ctx context.Context, db *sql.DB, opts Options) (*MediaManifest, error) {
	if strings.TrimSpace(opts.CacheDir) == "" {
		return nil, nil
	}
	if err := os.RemoveAll(filepath.Join(opts.RepoPath, "media")); err != nil {
		return nil, fmt.Errorf("reset media dir: %w", err)
	}
	rows, err := db.QueryContext(ctx, `
select coalesce(f.media_path, ''), coalesce(f.content_sha256, '')
from message_files f
join channels c on c.id = f.channel_id and c.workspace_id = f.workspace_id
where coalesce(f.media_path, '') <> ''
  and c.kind in ('public_channel', 'desktop_channel')
order by f.media_path, f.channel_id, f.ts, f.file_id
`)
	if err != nil {
		return nil, fmt.Errorf("query media files: %w", err)
	}
	defer func() { _ = rows.Close() }()
	manifest := &MediaManifest{}
	seen := map[string]struct{}{}
	for rows.Next() {
		var mediaPath, expectedHash string
		if err := rows.Scan(&mediaPath, &expectedHash); err != nil {
			return nil, err
		}
		if _, ok := seen[mediaPath]; ok {
			manifest.Files++
			continue
		}
		source, info, err := media.VerifiedFile(opts.CacheDir, mediaPath)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		// An unsafe path is a broken cache, not an absent file. Skipping it
		// silently let publish emit a manifest claiming the archive has no
		// media at all, which wipes attachments for every subscriber.
		if err != nil {
			return nil, fmt.Errorf("stat media %s: %w", mediaPath, err)
		}
		manifest.Files++
		seen[mediaPath] = struct{}{}
		rel := filepath.ToSlash(filepath.Join("media", mediaPath))
		target, err := media.RepoPath(opts.RepoPath, mediaPath)
		if err != nil {
			return nil, err
		}
		if err := copyFile(target, source); err != nil {
			return nil, fmt.Errorf("copy media %s: %w", mediaPath, err)
		}
		hash, err := media.FileSHA256(target)
		if err != nil {
			return nil, err
		}
		if expectedHash != "" && hash != expectedHash {
			return nil, fmt.Errorf("media hash mismatch for %s: got %s want %s", mediaPath, hash, expectedHash)
		}
		manifest.Items = append(manifest.Items, MediaFileManifest{Path: rel, Size: info.Size(), SHA256: hash})
		manifest.Bytes += info.Size()
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(manifest.Items) == 0 {
		return nil, nil
	}
	return manifest, nil
}

func importMedia(ctx context.Context, opts Options, manifest *MediaManifest) error {
	if manifest == nil || strings.TrimSpace(opts.CacheDir) == "" {
		return nil
	}
	for _, item := range manifest.Items {
		if err := ctx.Err(); err != nil {
			return err
		}
		mediaPath, ok := strings.CutPrefix(filepath.ToSlash(item.Path), "media/")
		if !ok || strings.TrimSpace(mediaPath) == "" {
			return fmt.Errorf("invalid media manifest path %q", item.Path)
		}
		source, _, err := media.VerifiedFile(opts.RepoPath, mediaPath)
		if err != nil {
			return err
		}
		hash, err := media.FileSHA256(source)
		if err != nil {
			return fmt.Errorf("hash media %s: %w", item.Path, err)
		}
		if item.SHA256 != "" && hash != item.SHA256 {
			return fmt.Errorf("media hash mismatch for %s: got %s want %s", item.Path, hash, item.SHA256)
		}
		target, err := media.LocalPath(opts.CacheDir, mediaPath)
		if err != nil {
			return err
		}
		if sameFileHash(target, hash) {
			continue
		}
		if err := copyFile(target, source); err != nil {
			return fmt.Errorf("copy media %s: %w", item.Path, err)
		}
	}
	return nil
}

func mediaMetadataMissing(ctx context.Context, db *sql.DB, manifest *MediaManifest) (bool, error) {
	if manifest == nil || len(manifest.Items) == 0 {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	paths := manifestedMediaPaths(manifest)
	if len(paths) == 0 {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	data, err := json.Marshal(paths)
	if err != nil {
		return false, err
	}
	var found int
	err = db.QueryRowContext(ctx, `select count(*) from (
  select distinct media_path from message_files
  where media_path in (select key from json_each(?))
  limit ?
)`, string(data), len(paths)).Scan(&found)
	if err != nil {
		return false, err
	}
	return found < len(paths), nil
}

type fileMediaRecord struct {
	MediaPath     string
	ContentSHA256 string
	ContentSize   int64
	FetchedAt     string
	FetchStatus   string
	FetchError    string
}

func fileMediaByKey(ctx context.Context, tx *sql.Tx) (map[fileMediaKey]fileMediaRecord, error) {
	rows, err := tx.QueryContext(ctx, `
select channel_id, ts, file_id, coalesce(media_path, ''), coalesce(content_sha256, ''),
       content_size, coalesce(fetched_at, ''), fetch_status, fetch_error
from message_files
where coalesce(media_path, '') <> ''
`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[fileMediaKey]fileMediaRecord{}
	for rows.Next() {
		var key fileMediaKey
		var record fileMediaRecord
		if err := rows.Scan(&key.channelID, &key.ts, &key.fileID, &record.MediaPath, &record.ContentSHA256, &record.ContentSize, &record.FetchedAt, &record.FetchStatus, &record.FetchError); err != nil {
			return nil, err
		}
		if key.valid() {
			out[key] = record
		}
	}
	return out, rows.Err()
}

func manifestedMediaPaths(manifest *MediaManifest) map[string]struct{} {
	manifested := map[string]struct{}{}
	if manifest != nil {
		for _, item := range manifest.Items {
			mediaPath, ok := strings.CutPrefix(filepath.ToSlash(item.Path), "media/")
			if ok && strings.TrimSpace(mediaPath) != "" {
				manifested[mediaPath] = struct{}{}
			}
		}
	}
	return manifested
}

func clearUnmanifestedFileMedia(ctx context.Context, tx *sql.Tx, manifest *MediaManifest) error {
	manifested := manifestedMediaPaths(manifest)
	rows, err := tx.QueryContext(ctx, `
select channel_id, ts, file_id, coalesce(media_path, '')
from message_files
where coalesce(media_path, '') <> ''
`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var clear []fileMediaKey
	for rows.Next() {
		var channelID, ts, fileID, mediaPath string
		if err := rows.Scan(&channelID, &ts, &fileID, &mediaPath); err != nil {
			return err
		}
		if _, ok := manifested[mediaPath]; !ok {
			clear = append(clear, fileMediaKey{channelID, ts, fileID})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(clear) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `
update message_files
set media_path = null, content_sha256 = null, content_size = 0, fetched_at = null,
    fetch_status = '', fetch_error = ''
where channel_id = ? and ts = ? and file_id = ?
`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, row := range clear {
		if _, err := stmt.ExecContext(ctx, row.channelID, row.ts, row.fileID); err != nil {
			return err
		}
	}
	return nil
}

func clearUnmanifestedImportedFileMedia(ctx context.Context, tx *sql.Tx, manifest *MediaManifest, imported map[fileMediaKey]struct{}) error {
	if len(imported) == 0 {
		return nil
	}
	manifested := manifestedMediaPaths(manifest)
	stmt, err := tx.PrepareContext(ctx, `
update message_files
set media_path = null, content_sha256 = null, content_size = 0, fetched_at = null,
    fetch_status = '', fetch_error = ''
where channel_id = ? and ts = ? and file_id = ?
  and coalesce(media_path, '') <> ''
  and coalesce(media_path, '') = ?
`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for key := range imported {
		var mediaPath string
		err := tx.QueryRowContext(ctx, `
select coalesce(media_path, '') from message_files
where channel_id = ? and ts = ? and file_id = ?
`, key.channelID, key.ts, key.fileID).Scan(&mediaPath)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if mediaPath == "" {
			continue
		}
		if _, ok := manifested[mediaPath]; ok {
			continue
		}
		if _, err := stmt.ExecContext(ctx, key.channelID, key.ts, key.fileID, mediaPath); err != nil {
			return err
		}
	}
	return nil
}

func preserveImportedFileMedia(ctx context.Context, tx *sql.Tx, existing map[fileMediaKey]fileMediaRecord) error {
	if len(existing) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `
update message_files
set media_path = ?, content_sha256 = ?, content_size = ?, fetched_at = ?,
    fetch_status = ?, fetch_error = ?
where channel_id = ? and ts = ? and file_id = ? and coalesce(media_path, '') = ''
`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for key, record := range existing {
		if _, err := stmt.ExecContext(ctx, record.MediaPath, nullableString(record.ContentSHA256), record.ContentSize, nullableString(record.FetchedAt), record.FetchStatus, record.FetchError, key.channelID, key.ts, key.fileID); err != nil {
			return err
		}
	}
	return nil
}

type fileMediaKey struct{ channelID, ts, fileID string }

// Keep the old NUL-delimited key restriction when associating cache metadata.
func (k fileMediaKey) valid() bool {
	return !strings.ContainsRune(k.channelID, 0) && !strings.ContainsRune(k.ts, 0) && !strings.ContainsRune(k.fileID, 0)
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func copyFile(dst, src string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src) //nolint:gosec // Source path is validated by caller.
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".copy-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, in); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func sameFileHash(path, hash string) bool {
	current, err := media.FileSHA256(path)
	return err == nil && current == hash
}
