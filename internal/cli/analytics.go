package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/report"
)

const analyticsUsage = `Usage: slacrawl analytics <subcommand> [flags]

Subcommands:
  digest  Per-channel activity summary for a window.
  quiet   Channels with no activity in the lookback window.
  trends  Week-over-week message counts per channel.
`

func (a *command) runAnalytics(ctx context.Context) error {
	fs := a.fs
	_, command, _ := strings.Cut(fs.Name(), " ")
	var since, channel string
	var weeks int
	switch command {
	case "quiet":
		fs.StringVar(&since, "since", "30d", "lookback window, e.g. 7d, 30d")
	case "trends":
		fs.IntVar(&weeks, "weeks", 8, "number of weeks")
		fs.StringVar(&channel, "channel", "", "channel id or name")
	}
	workspace := fs.String("workspace", "", "workspace id")
	formatFlag := fs.String("format", string(a.format), "output format: text|json|log")
	jsonOut := fs.Bool("json", false, "json output")
	if err := a.parse(ctx); err != nil {
		return err
	}

	var window time.Duration
	if command == "quiet" {
		var err error
		window, err = parseLookback(since)
		if err != nil {
			return fmt.Errorf("parse --since: %w", err)
		}
	}
	// Each channel allocates one bucket per week.
	const maxTrendWeeks = 520
	if weeks < 0 {
		return errors.New("--weeks must be zero or greater")
	}
	if weeks > maxTrendWeeks {
		return fmt.Errorf("--weeks must be %d or fewer", maxTrendWeeks)
	}
	outputFormat, err := resolveOutputFormat(*formatFlag, *jsonOut)
	if err != nil {
		return err
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	st, err := a.openReadableStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	workspaceID := coalesce(*workspace, cfg.WorkspaceID)
	if command == "quiet" {
		quiet, err := report.BuildQuiet(ctx, st, report.QuietOptions{Now: a.nowUTC(), Since: window, WorkspaceID: workspaceID})
		if err != nil {
			return err
		}
		return a.writeOutput("Analytics Quiet", quiet, outputFormat, true)
	}
	trends, err := report.BuildTrends(ctx, st, report.TrendsOptions{Now: a.nowUTC(), Weeks: weeks, WorkspaceID: workspaceID, Channel: channel})
	if err != nil {
		return err
	}
	return a.writeOutput("Analytics Trends", trends, outputFormat, true)
}
