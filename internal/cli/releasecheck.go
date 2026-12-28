package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/openclaw/crawlkit/releasecheck"
	"github.com/openclaw/slacrawl/internal/config"
)

const slacrawlUpgradeHint = "brew upgrade openclaw/tap/slacrawl"

func slacrawlReleaseCheckOptions(force bool) releasecheck.Options {
	cfg := config.Default()
	return releasecheck.Options{
		AppName:        "slacrawl",
		Owner:          "openclaw",
		Repo:           "slacrawl",
		CurrentVersion: version,
		CacheDir:       cfg.CacheDir,
		Force:          force,
	}
}

func (a *command) maybeNotifyRelease(ctx context.Context, args []string) {
	_, _ = releasecheck.Notify(ctx, releasecheck.NotifyOptions{
		Options:     slacrawlReleaseCheckOptions(false),
		Stderr:      a.Stderr,
		InstallHint: slacrawlUpgradeHint,
		Args:        args,
		JSONOutput:  a.format == FormatJSON,
		IsTerminal:  releasecheck.StderrIsTerminal(),
	})
}

func (a *command) runCheckUpdate(ctx context.Context) error {
	fs := a.fs
	format := a.format
	jsonOut := fs.Bool("json", false, "write JSON output")
	force := fs.Bool("force", false, "force a fresh release check")
	if err := a.parse(ctx); err != nil {
		return err
	}
	if *jsonOut {
		format = FormatJSON
	}
	result, err := releasecheck.Check(ctx, slacrawlReleaseCheckOptions(*force))
	if err != nil && !errors.Is(err, releasecheck.ErrSkipped) {
		return err
	}
	if format == FormatJSON {
		return a.writeJSON(result)
	}
	_, err = fmt.Fprint(a.Stdout, releasecheck.StatusText("slacrawl", slacrawlUpgradeHint, result))
	return err
}
