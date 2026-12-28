package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/share"
)

func (a *command) parseShare(ctx context.Context) (config.Config, error) {
	fs := a.fs
	repo := fs.String("repo", "", "local git repo path")
	remote := fs.String("remote", "", "git remote")
	branch := fs.String("branch", "", "git branch")
	noMedia := fs.Bool("no-media", false, "skip cached media")
	if err := a.parse(ctx); err != nil {
		return config.Config{}, err
	}
	cfg := a.cfg
	cfg.Share.RepoPath = coalesce(*repo, cfg.Share.RepoPath)
	cfg.Share.Remote = coalesce(*remote, cfg.Share.Remote)
	cfg.Share.Branch = coalesce(*branch, cfg.Share.Branch)
	if flagWasSet(fs, "no-media") {
		cfg.Share.Media = new(!*noMedia)
	} else if fs.Name() == "subscribe" {
		cfg.Share.Media = new(cfg.ShareMediaEnabled())
	}
	return cfg, a.configErr
}

func (a *command) runPublish(ctx context.Context) error {
	fs := a.fs
	message := fs.String("message", "", "commit message")
	tag := fs.String("tag", "", "immutable snapshot tag")
	noCommit := fs.Bool("no-commit", false, "skip git commit")
	push := fs.Bool("push", false, "push to origin")
	cfg, err := a.parseShare(ctx)
	if err != nil {
		return err
	}
	if *noCommit && strings.TrimSpace(*tag) != "" {
		return errors.New("publish --tag requires a commit")
	}
	if *noCommit && *push {
		return errors.New("publish --push requires a commit")
	}
	policy := admission.FromConfig(cfg.Sync.IncludeDMs)
	if err := share.ValidateExportPolicy(policy); err != nil {
		return err
	}
	st, err := a.openStore(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	opts, err := shareOptions(cfg)
	if err != nil {
		return err
	}
	opts.Tag = strings.TrimSpace(*tag)
	opts.DMPolicy = policy
	if err := share.ValidateTag(ctx, opts); err != nil {
		return err
	}
	manifest, err := share.Export(ctx, st, opts)
	if err != nil {
		return err
	}
	committed := false
	if !*noCommit {
		committed, err = share.Commit(ctx, opts, *message)
		if err != nil {
			return err
		}
	}
	createdTag, err := share.CreateImmutableTag(ctx, opts)
	if err != nil {
		return err
	}
	if *push {
		if err := share.Push(ctx, opts); err != nil {
			return err
		}
		if err := share.MarkImported(ctx, st, manifest); err != nil {
			return err
		}
	}
	return a.writeOutput("Publish", map[string]any{
		"repo_path":    opts.RepoPath,
		"remote":       opts.Remote,
		"generated_at": manifest.GeneratedAt,
		"tables":       manifest.Tables,
		"media":        manifest.Media,
		"committed":    committed,
		"tag":          createdTag,
		"pushed":       *push,
	}, a.format, true)
}

func (a *command) runSubscribe(ctx context.Context) error {
	fs := a.fs
	dbPath := fs.String("db", "", "database path")
	staleAfter := fs.String("stale-after", "", "auto-refresh age threshold")
	noAutoUpdate := fs.Bool("no-auto-update", false, "disable read-time auto refresh")
	noImport := fs.Bool("no-import", false, "skip initial import")
	cfg, err := a.parseShare(ctx)
	if err != nil {
		return err
	}
	cfg.DBPath = coalesce(*dbPath, cfg.DBPath)
	cfg.Share.StaleAfter = coalesce(*staleAfter, cfg.Share.StaleAfter)
	if fs.NArg() == 1 {
		cfg.Share.Remote = fs.Arg(0)
	}
	if strings.TrimSpace(cfg.Share.Remote) == "" {
		return errors.New("subscribe requires a remote")
	}
	if err := rejectUnparseableStaleAfter(cfg.Share.StaleAfter); err != nil {
		return err
	}
	policy := admission.FromConfig(cfg.Sync.IncludeDMs)
	if !*noImport {
		if err := share.ValidateImportPolicy(policy); err != nil {
			return err
		}
	}

	cfg.Share.Remote = strings.TrimSpace(cfg.Share.Remote)
	cfg.Share.AutoUpdate = !*noAutoUpdate
	cfg.Slack.Bot.Enabled = false
	cfg.Slack.App.Enabled = false
	cfg.Slack.User.Enabled = false
	cfg.Slack.Desktop.Enabled = false
	cfg.Slack.Desktop.Path = ""
	if *noImport {
		if err := cfg.Save(a.configPath); err != nil {
			return err
		}
		return a.writeOutput("Subscribe", map[string]any{
			"config_path": a.configPath,
			"repo_path":   cfg.Share.RepoPath,
			"remote":      cfg.Share.Remote,
		}, a.format, true)
	}

	opts, err := shareOptions(cfg)
	if err != nil {
		return err
	}
	opts.DMPolicy = policy
	if err := share.Pull(ctx, opts); err != nil {
		return err
	}
	st, err := a.openStore(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	manifest, imported, err := share.ImportIfChanged(ctx, st, opts)
	if err != nil {
		return err
	}
	if err := cfg.Save(a.configPath); err != nil {
		return err
	}
	return a.writeOutput("Subscribe", map[string]any{
		"config_path":  a.configPath,
		"repo_path":    opts.RepoPath,
		"remote":       opts.Remote,
		"generated_at": manifest.GeneratedAt,
		"tables":       manifest.Tables,
		"media":        manifest.Media,
		"imported":     imported,
	}, a.format, true)
}

func rejectUnparseableStaleAfter(value string) error {
	if _, err := time.ParseDuration(value); err != nil {
		hint := "15m or 2h"
		if strings.Contains(err.Error(), `unit "d"`) {
			hint = "2160h for 90 days"
		}
		return fmt.Errorf("invalid --stale-after %q: use a duration such as %s: %w", value, hint, err)
	}
	return nil
}

func (a *command) runUpdate(ctx context.Context) error {
	fs := a.fs
	ref := fs.String("ref", "", "historical git ref to import")
	restore := fs.Bool("restore", false, "exactly replace snapshot tables instead of merging")
	cfg, err := a.parseShare(ctx)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*ref) != "" && !*restore {
		return errors.New("update --ref requires --restore because historical snapshots replace local rows")
	}
	policy := admission.FromConfig(cfg.Sync.IncludeDMs)
	if err := share.ValidateImportPolicy(policy); err != nil {
		return err
	}
	st, err := a.openStore(cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	opts, err := shareOptions(cfg)
	if err != nil {
		return err
	}
	opts.DMPolicy = policy
	var manifest share.Manifest
	var imported bool
	if strings.TrimSpace(*ref) == "" {
		if err := share.Pull(ctx, opts); err != nil {
			return err
		}
		if *restore {
			manifest, err = share.Restore(ctx, st, opts)
			imported = err == nil
		} else {
			manifest, imported, err = share.ImportIfChanged(ctx, st, opts)
		}
		if err != nil {
			return err
		}
	} else {
		manifest, err = share.RestoreAt(ctx, st, opts, *ref)
		if err != nil {
			return err
		}
		imported = true
	}
	return a.writeOutput("Update", map[string]any{
		"repo_path":    opts.RepoPath,
		"remote":       opts.Remote,
		"generated_at": manifest.GeneratedAt,
		"tables":       manifest.Tables,
		"media":        manifest.Media,
		"imported":     imported,
		"ref":          strings.TrimSpace(*ref),
		"restore":      *restore,
	}, a.format, true)
}

func shareOptions(cfg config.Config) (share.Options, error) {
	expandedRepo, err := config.ExpandPath(cfg.Share.RepoPath)
	if err != nil {
		return share.Options{}, err
	}
	expandedCache, err := config.ExpandPath(cfg.CacheDir)
	if err != nil {
		return share.Options{}, err
	}
	branch := cfg.Share.Branch
	if strings.TrimSpace(branch) == "" {
		branch = "main"
	}
	return share.Options{
		RepoPath:     expandedRepo,
		Remote:       strings.TrimSpace(cfg.Share.Remote),
		Branch:       branch,
		CacheDir:     expandedCache,
		IncludeMedia: cfg.ShareMediaEnabled(),
	}, nil
}
