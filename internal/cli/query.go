package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/store"
)

func (a *command) runSearch(ctx context.Context) error {
	fs := a.fs
	fs.Usage = func() { printSearchUsage(fs.Output()) }
	workspace := fs.String("workspace", "", "workspace id")
	limit := fs.Int("limit", 50, "row limit")
	modeFlag := fs.String("mode", "", "search mode")
	// Preserve the boolean spellings accepted by the original search CLI.
	var rawFTS bool
	fs.BoolFunc("raw-fts", "use raw SQLite FTS5 MATCH syntax", func(value string) error {
		switch strings.ToLower(value) {
		case "true", "yes", "1":
			rawFTS = true
		case "false", "no", "0":
			rawFTS = false
		default:
			return errors.New("--raw-fts expects true, yes, 1, false, no or 0")
		}
		return nil
	})
	if err := a.parse(ctx); err != nil {
		return err
	}
	query := strings.TrimSpace(strings.Join(fs.Args(), " "))
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	mode, err := resolveSearchMode(*modeFlag, cfg.Search.DefaultMode, rawFTS)
	if err != nil {
		return err
	}
	st, err := a.openReadableStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	results, err := st.SearchMessages(ctx, store.SearchOptions{
		WorkspaceID: coalesce(*workspace, cfg.WorkspaceID),
		Query:       query,
		Limit:       store.RequireLimit(*limit),
		Mode:        mode,
	})
	if err != nil {
		return err
	}
	if err := a.writeOutput("Search", results, a.format, false); err != nil {
		return err
	}
	if len(results) == 0 && a.format == FormatText {
		a.writeSearchNoRowsHint(ctx, st)
	}
	return nil
}

func resolveSearchMode(flagMode string, configMode string, rawFTS bool) (store.SearchMode, error) {
	if rawFTS {
		return store.SearchModeRawFTS, nil
	}
	mode := strings.ToLower(strings.TrimSpace(coalesce(flagMode, configMode)))
	switch mode {
	case "", "auto", "fts":
		return store.SearchModeAuto, nil
	case "phrase":
		return store.SearchModePhrase, nil
	case "terms", "literal":
		return store.SearchModeTerms, nil
	case "raw-fts", "raw":
		return store.SearchModeRawFTS, nil
	default:
		return "", fmt.Errorf("invalid search mode %q: use auto, phrase, terms, or raw-fts", mode)
	}
}

func (a *App) writeSearchNoRowsHint(ctx context.Context, st *store.Store) {
	status, err := st.Status(ctx)
	if err != nil {
		return
	}
	lastSync := "-"
	if !status.LastSyncAt.IsZero() {
		lastSync = status.LastSyncAt.Format(time.RFC3339)
	}
	_, _ = fmt.Fprintf(a.Stdout, "\nhint: no matches in %d local messages; last sync %s; for recent Slack Desktop data run `slacrawl sync --source wiretap`\n", status.Messages, lastSync)
}

func (a *command) runMessages(ctx context.Context) error {
	fs := a.fs
	fs.Usage = func() { printMessagesUsage(fs.Output()) }
	var parsed slacrawlMessagesArgs
	fs.StringVar(&parsed.Thread, "thread", "", "exact thread root timestamp (cloud mode)")
	fs.StringVar(&parsed.Workspace, "workspace", "", "workspace id")
	fs.StringVar(&parsed.Channel, "channel", "", "channel id")
	fs.StringVar(&parsed.Author, "author", "", "user id")
	fs.IntVar(&parsed.Limit, "limit", 50, "row limit")
	if err := a.parse(ctx); err != nil {
		return err
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	if cfg.Remote.Mode == "cloud" {
		results, err := remoteMessages(ctx, cfg, parsed)
		if err != nil {
			return err
		}
		return a.writeOutput("Messages", results, a.format, false)
	}
	if parsed.Thread != "" {
		return errors.New("--thread requires cloud mode")
	}
	st, err := a.openReadableStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	results, err := st.Messages(ctx, coalesce(parsed.Workspace, cfg.WorkspaceID), parsed.Channel, parsed.Author, store.RequireLimit(parsed.Limit))
	if err != nil {
		return err
	}
	return a.writeOutput("Messages", results, a.format, false)
}

func (a *command) runMentions(ctx context.Context) error {
	fs := a.fs
	workspaceID := fs.String("workspace", "", "workspace id")
	target := fs.String("target", "", "target id or label")
	limit := fs.Int("limit", 50, "row limit")
	if err := a.parse(ctx); err != nil {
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
	results, err := st.Mentions(ctx, coalesce(*workspaceID, cfg.WorkspaceID), *target, store.RequireLimit(*limit))
	if err != nil {
		return err
	}
	return a.writeOutput("Mentions", results, a.format, false)
}

func (a *command) runSQL(ctx context.Context) error {
	a.fs.Usage = func() { printSQLUsage(a.fs.Output()) }
	if err := a.parse(ctx); err != nil {
		return err
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	query := strings.TrimSpace(strings.Join(a.fs.Args(), " "))
	if query == "" {
		data, err := readAllContext(ctx, os.Stdin)
		if err != nil {
			return err
		}
		query = strings.TrimSpace(string(data))
	}
	if query == "" {
		return errors.New("sql query required")
	}
	st, err := a.openReadableStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	results, err := st.QueryReadOnly(ctx, query)
	if err != nil {
		return err
	}
	return a.writeOutput("SQL", results, a.format, false)
}

type slacrawlMessagesArgs struct {
	Thread, Workspace, Channel, Author string
	Limit                              int
}

func (a *command) runDirectory(ctx context.Context) error {
	fs := a.fs
	command := fs.Name()
	workspace := fs.String("workspace", "", "workspace id")
	limit := fs.Int("limit", 100, "row limit")
	var kind string
	if command == "channels" {
		fs.StringVar(&kind, "kind", "", "channel kind")
	}
	if err := a.parse(ctx); err != nil {
		return err
	}
	cfg, err := a.cfg, a.configErr
	if err != nil {
		return err
	}
	if *limit <= 0 {
		return fmt.Errorf("%s --limit must be positive", command)
	}
	resolvedKind := normalizeChannelKind(kind)
	if resolvedKind != "" && !isValidChannelKind(resolvedKind) {
		return fmt.Errorf("invalid channel kind %q: use im, mpim, public, private, public_channel, or private_channel", kind)
	}
	st, err := a.openReadableStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	workspaceID := coalesce(*workspace, cfg.WorkspaceID)
	if command == "users" {
		results, err := st.Users(ctx, workspaceID, fs.Arg(0), *limit)
		if err != nil {
			return err
		}
		return a.writeOutput("Users", results, a.format, false)
	}
	results, err := st.ChannelsByKind(ctx, workspaceID, fs.Arg(0), resolvedKind, *limit)
	if err != nil {
		return err
	}
	return a.writeOutput("Channels", results, a.format, false)
}

func readAllContext(ctx context.Context, r io.Reader) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(r)
		done <- result{data: data, err: err}
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-done:
		if res.err != nil {
			return nil, res.err
		}
		return res.data, nil
	}
}

func printSearchUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  slacrawl search [flags] <query>

Flags:
  -workspace string  workspace id
  -limit int         row limit (default 50)
  -mode string       search mode: auto, phrase, terms, or raw-fts
  -raw-fts           treat query as raw SQLite FTS5 MATCH syntax
`)
}

func printMessagesUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  slacrawl messages [flags]

Flags:
  -workspace string  workspace id
  -channel string    channel id
  -author string     user id
  -thread string     exact thread root timestamp (cloud mode)
  -limit int         row limit (default 50)
`)
}

func printSQLUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  slacrawl sql <select query>

Runs a read-only SELECT query against the local archive.
`)
}
