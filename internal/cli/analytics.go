package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"time"

	"github.com/openclaw/slacrawl/internal/report"
)

func (a *App) runAnalytics(ctx context.Context, configPath string, args []string, format OutputFormat) error {
	if len(args) == 0 || (len(args) == 1 && hasHelpArg(args)) {
		_, _ = fmt.Fprint(a.Stdout, `Usage: slacrawl analytics <subcommand> [flags]

Subcommands:
  digest  Per-channel activity summary for a window.
  quiet   Channels with no activity in the lookback window.
  trends  Week-over-week message counts per channel.
`)
		return nil
	}
	command := args[0]
	fs := flag.NewFlagSet("analytics "+command, flag.ContinueOnError)
	var since, channel string
	var weeks int
	switch command {
	case "digest":
		return a.runDigest(ctx, configPath, args[1:], format)
	case "quiet":
		fs.StringVar(&since, "since", "30d", "lookback window, e.g. 7d, 30d")
	case "trends":
		fs.IntVar(&weeks, "weeks", 8, "number of weeks")
		fs.StringVar(&channel, "channel", "", "channel id or name")
	default:
		return fmt.Errorf("unknown analytics subcommand: %s; known: digest, quiet, trends", command)
	}
	workspace := fs.String("workspace", "", "workspace id")
	formatFlag := fs.String("format", string(format), "output format: text|json|log")
	jsonOut := fs.Bool("json", false, "json output")
	if err := a.parseCommandFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments: %q", fs.Name(), fs.Args())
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
	cfg, err := loadConfig(configPath)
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
