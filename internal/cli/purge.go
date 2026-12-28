package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/media"
	"github.com/openclaw/slacrawl/internal/store"
)

type purgeResponse struct {
	Cutoff                 time.Time `json:"cutoff"`
	WorkspaceID            string    `json:"workspace_id,omitempty"`
	DryRun                 bool      `json:"dry_run"`
	Messages               int64     `json:"messages"`
	MessageEvents          int64     `json:"message_events"`
	CompactedMessageEvents int64     `json:"compacted_message_events"`
	KeepMessageEvents      int       `json:"keep_message_events,omitempty"`
	MessageFiles           int64     `json:"message_files"`
	Mentions               int64     `json:"mentions"`
	EmbeddingJobs          int64     `json:"embedding_jobs"`
	FTSEntries             int64     `json:"fts_entries"`
	CachedMediaFiles       int64     `json:"cached_media_files"`
	CachedMediaBytes       int64     `json:"cached_media_bytes"`
	CachedMediaDeleted     int64     `json:"cached_media_deleted"`
	CachedMediaMissing     int64     `json:"cached_media_missing"`
	CachedMediaRetained    int64     `json:"cached_media_retained"`
	CachedMediaFailures    []string  `json:"cached_media_failures,omitempty"`
	KeepMedia              bool      `json:"keep_media"`
	Vacuumed               bool      `json:"vacuumed"`
}

func (a *command) runPurge(ctx context.Context) error {
	fs := a.fs
	fs.Usage = func() { printPurgeUsage(fs.Output()) }
	before := fs.String("before", "", "delete messages before RFC3339 timestamp or YYYY-MM-DD")
	olderThan := fs.String("older-than", "", "delete messages older than duration, such as 90d or 2160h")
	workspaceID := fs.String("workspace", "", "limit purge to workspace id")
	force := fs.Bool("force", false, "execute deletion instead of previewing")
	keepMedia := fs.Bool("keep-media", false, "retain unreferenced cached media files")
	keepMessageEvents := fs.Int("keep-message-events", 0, "keep newest message events per source and type")
	dedupe := fs.Bool("dedupe-message-events", false, "remove repeated events only, without a message cutoff")
	vacuum := fs.Bool("vacuum", false, "compact the SQLite database after deletion")
	if err := a.parse(ctx); err != nil {
		return err
	}
	if *vacuum && !*force {
		return errors.New("--vacuum requires --force")
	}
	workspace := strings.TrimSpace(*workspaceID)
	if *dedupe {
		for _, name := range []string{"before", "older-than", "keep-media", "keep-message-events"} {
			if flagWasSet(fs, name) {
				return fmt.Errorf("cannot combine --dedupe-message-events with --%s", name)
			}
		}
		return a.dedupeEvents(ctx, workspace, *force, *vacuum)
	}
	if (*before == "") == (*olderThan == "") {
		return errors.New("exactly one of --before or --older-than is required")
	}
	if flagWasSet(fs, "keep-message-events") && *keepMessageEvents <= 0 {
		return errors.New("--keep-message-events must be greater than zero")
	}

	now := a.nowUTC()
	cutoff, err := resolvePurgeCutoff(now, *before, *olderThan)
	if err != nil {
		return err
	}
	if cutoff.After(now) {
		return errors.New("purge cutoff cannot be in the future")
	}

	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	st, err := a.openStore(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	opts := store.PurgeOptions{
		Before:            cutoff,
		WorkspaceID:       workspace,
		Delete:            *force,
		KeepMessageEvents: *keepMessageEvents,
	}
	var report store.PurgeReport
	var mediaDeleted, mediaMissing, mediaRetained int64
	var mediaFailures []string
	var mediaErrors []error
	var postCommitErr error
	hasCache := strings.TrimSpace(cfg.CacheDir) != ""
	preview := opts
	preview.Delete = false

	switch {
	case *keepMedia || !*force:
		report, err = st.PurgeMessages(ctx, opts)
		if err != nil {
			return err
		}
	case !hasCache:
		selected, err := st.PurgeMessages(ctx, preview)
		if err != nil {
			return err
		}
		if len(selected.Media) != 0 {
			return errors.New("cache dir is required to remove cached media; use --keep-media to retain it")
		}
		// Recheck under the writer lock in case a reference arrived after preview.
		opts.RequireNoMedia = true
		report, err = st.PurgeMessages(ctx, opts)
		if err != nil {
			return fmt.Errorf("purge without cache dir: %w", err)
		}
	}

	if !*keepMedia && hasCache {
		committed := false
		err := media.WithCacheLock(ctx, cfg.CacheDir, func() error {
			if *force {
				selected, err := st.PurgeMessages(ctx, preview)
				if err != nil {
					return err
				}
				for _, item := range selected.Media {
					if err := media.ValidateCachedFile(cfg.CacheDir, item.Path); err != nil {
						return fmt.Errorf("validate cached media %q: %w", item.Path, err)
					}
				}
				report, err = st.PurgeMessages(ctx, opts)
				if err != nil {
					return err
				}
				committed = true
			}

			// Include orphaned files left by a previous interrupted cleanup.
			cached, err := media.ListCachedFiles(cfg.CacheDir)
			if err != nil {
				return fmt.Errorf("list cached media: %w", err)
			}
			candidates := mergePurgeMedia(report.Media, cached)
			if !*force {
				report.Media, mediaRetained, err = st.UnreferencedPurgeMediaAfter(ctx, candidates, report.Media)
				return err
			}
			mediaRetained, err = st.WithUnreferencedPurgeMedia(ctx, candidates, func(items []store.PurgeMedia) error {
				report.Media = items
				mediaDeleted, mediaMissing, mediaFailures, mediaErrors = removePurgeMedia(cfg.CacheDir, items)
				return nil
			})
			return err
		})
		if err != nil {
			if !committed {
				return err
			}
			postCommitErr = err
		}
	}
	response := purgeResponseFromStore(cutoff, opts.WorkspaceID, !*force, *keepMedia, opts.KeepMessageEvents, report)
	response.CachedMediaDeleted = mediaDeleted
	response.CachedMediaMissing = mediaMissing
	response.CachedMediaRetained = mediaRetained
	response.CachedMediaFailures = mediaFailures
	if *vacuum {
		if err := st.Vacuum(ctx); err != nil {
			postCommitErr = errors.Join(postCommitErr, fmt.Errorf("vacuum database: %w", err))
		} else {
			response.Vacuumed = true
		}
	}
	if err := a.writeOutput("Purge", response, a.format, true); err != nil {
		if *force {
			return fmt.Errorf("database purge committed; write output: %w", err)
		}
		return err
	}
	if len(mediaErrors) > 0 {
		postCommitErr = errors.Join(postCommitErr, fmt.Errorf("failed to remove %d cached media files: %w", len(mediaErrors), errors.Join(mediaErrors...)))
	}
	if postCommitErr != nil {
		return fmt.Errorf("database purge committed; post-purge steps failed: %w", postCommitErr)
	}
	return nil
}

func (a *command) dedupeEvents(ctx context.Context, workspace string, force, vacuum bool) error {
	if a.configErr != nil {
		return a.configErr
	}
	if a.cfg.Remote.Mode == "cloud" {
		return errors.New("local archive access is disabled in cloud mode")
	}
	st, err := store.OpenEventMaintenance(ctx, a.cfg.DBPath, force)
	if err != nil {
		return err
	}
	defer st.Close()
	count, err := st.DedupeMessageEvents(ctx, workspace, force)
	if err != nil {
		return fmt.Errorf("deduplicate message events: %w", err)
	}
	if vacuum {
		if err := st.Vacuum(ctx); err != nil {
			return fmt.Errorf("event cleanup committed; vacuum database: %w", err)
		}
	}
	response := struct {
		WorkspaceID            string `json:"workspace_id,omitempty"`
		DryRun                 bool   `json:"dry_run"`
		CompactedMessageEvents int64  `json:"compacted_message_events"`
		Vacuumed               bool   `json:"vacuumed"`
	}{workspace, !force, count, vacuum}
	err = a.writeOutput("Duplicate message events", response, a.format, true)
	if err != nil && force {
		return fmt.Errorf("event cleanup committed; write output: %w", err)
	}
	return err
}

func mergePurgeMedia(selected []store.PurgeMedia, cached []media.CachedFile) []store.PurgeMedia {
	byPath := make(map[string]store.PurgeMedia, len(cached))
	add := func(item store.PurgeMedia) {
		if existing, ok := byPath[item.Path]; !ok || item.Size > existing.Size {
			byPath[item.Path] = item
		}
	}
	for _, item := range selected {
		add(item)
	}
	for _, file := range cached {
		add(store.PurgeMedia(file))
	}
	items := make([]store.PurgeMedia, 0, len(byPath))
	for _, item := range byPath {
		items = append(items, item)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Path < items[j].Path })
	return items
}

func removePurgeMedia(cacheDir string, items []store.PurgeMedia) (deleted, missing int64, failures []string, errs []error) {
	for _, item := range items {
		removed, err := media.RemoveCachedFile(cacheDir, item.Path)
		if err != nil {
			failures = append(failures, item.Path)
			errs = append(errs, fmt.Errorf("%s: %w", item.Path, err))
			continue
		}
		if removed {
			deleted++
		} else {
			missing++
		}
	}
	return deleted, missing, failures, errs
}

func resolvePurgeCutoff(now time.Time, before, olderThan string) (time.Time, error) {
	if value := strings.TrimSpace(before); value != "" {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02"} {
			if parsed, err := time.Parse(layout, value); err == nil {
				return parsed.UTC(), nil
			}
		}
		return time.Time{}, fmt.Errorf("invalid --before %q: use RFC3339 or YYYY-MM-DD", before)
	}
	duration, err := parseLookback(olderThan)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid --older-than %q: %w", olderThan, err)
	}
	if duration <= 0 {
		return time.Time{}, errors.New("--older-than must be greater than zero")
	}
	return now.Add(-duration), nil
}

func purgeResponseFromStore(cutoff time.Time, workspaceID string, dryRun, keepMedia bool, keepMessageEvents int, report store.PurgeReport) purgeResponse {
	response := purgeResponse{
		Cutoff:                 cutoff,
		WorkspaceID:            workspaceID,
		DryRun:                 dryRun,
		Messages:               report.Messages,
		MessageEvents:          report.MessageEvents,
		CompactedMessageEvents: report.CompactedMessageEvents,
		KeepMessageEvents:      keepMessageEvents,
		MessageFiles:           report.MessageFiles,
		Mentions:               report.Mentions,
		EmbeddingJobs:          report.EmbeddingJobs,
		FTSEntries:             report.FTSEntries,
		CachedMediaFiles:       int64(len(report.Media)),
		KeepMedia:              keepMedia,
	}
	for _, item := range report.Media {
		response.CachedMediaBytes += item.Size
	}
	return response
}

func printPurgeUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  slacrawl purge (--before <time> | --older-than <duration>) [flags]
  slacrawl purge --dedupe-message-events [--workspace <id>] [--force [--vacuum]]

Preview is the default. With a cutoff, --force deletes matching messages
and their related rows. Event deduplication never removes messages.

Flags:
  -before string       RFC3339 timestamp or YYYY-MM-DD cutoff
  -older-than string   relative cutoff, such as 90d or 2160h
  -workspace string    limit purge to one workspace
  -force               execute deletion
  -keep-media          retain unreferenced cached media files
  -dedupe-message-events
                       remove consecutive equivalent events only
  -keep-message-events int
                       keep newest events per message, source, and type
  -vacuum              compact the database after deletion; requires --force
`)
}
