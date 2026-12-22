package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/config"
)

type App struct {
	Stdout io.Writer
	Stderr io.Writer

	configPath    string
	now           func() time.Time
	httpClient    *http.Client
	apiURL        string
	readBuildInfo func() (*debug.BuildInfo, bool)
}

type OutputFormat string

const (
	FormatText OutputFormat = "text"
	FormatJSON OutputFormat = "json"
	FormatLog  OutputFormat = "log"
)

var version = "dev"

func New() *App {
	return &App{
		Stdout: os.Stdout,
		Stderr: os.Stderr,
	}
}

func (a *App) nowUTC() time.Time {
	if a.now != nil {
		return a.now().UTC()
	}
	return time.Now().UTC()
}

// Each invocation owns its flag set. Commands register their options before
// parse resolves configuration or allows any work to begin.
type command struct {
	*App
	fs        *flag.FlagSet
	args      []string
	global    slacrawlRootArgs
	help      bool
	format    OutputFormat
	cfg       config.Config
	configErr error
}

var commands = map[string]func(*command, context.Context) error{
	"acquire":                (*command).runAcquire,
	"analytics digest":       (*command).runDigest,
	"analytics quiet":        (*command).runAnalytics,
	"analytics trends":       (*command).runAnalytics,
	"channels":               (*command).runDirectory,
	"check-update":           (*command).runCheckUpdate,
	"completion":             (*command).runCompletion,
	"delivery init":          (*command).runDelivery,
	"delivery stage-seed":    (*command).runDelivery,
	"delivery stage-changes": (*command).runDelivery,
	"delivery deliver":       (*command).runDelivery,
	"delivery cycle":         (*command).runDelivery,
	"digest":                 (*command).runDigest,
	"doctor":                 (*command).runDoctor,
	"export prepare":         (*command).runExport,
	"export build":           (*command).runExport,
	"export verify":          (*command).runExport,
	"files":                  (*command).runFiles,
	"files fetch":            (*command).runFiles,
	"import":                 (*command).runImport,
	"init":                   (*command).runInit,
	"mentions":               (*command).runMentions,
	"messages":               (*command).runMessages,
	"metadata":               (*command).runMetadata,
	"publish":                (*command).runPublish,
	"purge":                  (*command).runPurge,
	"remote login":           (*command).runRemoteLogin,
	"remote status":          (*command).runRemote,
	"remote whoami":          (*command).runRemote,
	"report":                 (*command).runReport,
	"search":                 (*command).runSearch,
	"sql":                    (*command).runSQL,
	"status":                 (*command).runStatus,
	"subscribe":              (*command).runSubscribe,
	"sync":                   (*command).runSync,
	"tail":                   (*command).runTail,
	"tui":                    (*command).runTUI,
	"update":                 (*command).runUpdate,
	"users":                  (*command).runDirectory,
	"version":                (*command).runVersion,
	"watch":                  (*command).runWatch,
}

var groupHelp = map[string]string{
	"analytics": analyticsUsage,
	"delivery":  deliveryUsage,
	"export":    exportUsage,
	"remote":    remoteUsage,
}

func (a App) Run(ctx context.Context, args []string) error {
	if a.Stdout == nil {
		a.Stdout = io.Discard
	}
	c := &command{App: &a}
	return c.dispatch(ctx, args)
}

func (c *command) dispatch(ctx context.Context, args []string) error {
	rest, err := c.parseRoot(args)
	if err != nil {
		return err
	}
	if c.global.Version && !c.help {
		if len(rest) > 0 {
			return errors.New("--version does not accept arguments")
		}
		_, err := fmt.Fprintln(c.Stdout, version)
		return err
	}
	if len(rest) == 0 {
		c.setColorEnabled(FormatText, true)
		c.printHelp()
		return nil
	}
	name := rest[0]
	if strings.TrimSpace(name) == "" && !c.help {
		return errors.New("command cannot be blank. Use slacrawl --help to list commands")
	}
	rest = rest[1:]
	if c.help && groupHelp[name] != "" {
		rest = options(nil).helpPath(name, rest)
	}
	if strings.Contains(name, " ") && !c.help {
		return fmt.Errorf("unknown command: %s", name)
	}
	if len(rest) > 0 && commands[name+" "+rest[0]] != nil {
		name += " " + rest[0]
		rest = rest[1:]
	}
	// Preserve existing bare-help aliases without taking "help" away from
	// directory queries, import paths or subscription remotes.
	if len(rest) == 1 && rest[0] == "help" {
		switch name {
		case "analytics", "delivery", "export", "files", "files fetch", "messages", "purge", "search", "sql":
			c.help = true
		}
	}
	if usage, ok := groupHelp[name]; ok {
		if len(rest) != 0 && !c.help {
			return fmt.Errorf("unknown %s subcommand: %s", name, rest[0])
		}
		_, err := io.WriteString(c.Stdout, usage)
		return err
	}
	run := commands[name]
	if run == nil {
		if c.help {
			c.setColorEnabled(FormatText, true)
			c.printHelp()
			return nil
		}
		return fmt.Errorf("unknown command: %s", name)
	}
	c.format = FormatText
	if !c.help {
		c.format, err = resolveOutputFormat(c.global.Format, c.global.JSON)
		if err != nil {
			return err
		}
	}
	for {
		c.args = rest
		c.fs = flag.NewFlagSet(name, flag.ContinueOnError)
		c.fs.SetOutput(io.Discard) // main prints returned errors once.
		err = run(c, ctx)
		if !c.help || !errors.Is(err, flag.ErrHelp) {
			return err
		}
		// Help stops after registration. Use the parent's real flag set
		// to distinguish nested commands from values before printing.
		if sub := flagOptions(c.fs).helpPath(name, rest); len(sub) > 0 {
			name, rest = name+" "+sub[0], sub[1:]
			run = commands[name]
			continue
		}
		var buf bytes.Buffer
		c.fs.SetOutput(&buf)
		c.fs.Usage()
		_, err = buf.WriteTo(c.Stdout)
		return err
	}
}

func (c *command) runVersion(ctx context.Context) error {
	c.fs.Usage = func() { _, _ = fmt.Fprintln(c.fs.Output(), "Usage: slacrawl version\n\nPrint the installed version.") }
	if err := c.parse(ctx); err != nil {
		return err
	}
	return c.writeOutput("Version", map[string]string{"version": version}, c.format, false)
}

func (c *command) prepare(ctx context.Context) error {
	c.setColorEnabled(c.format, c.global.NoColor)
	name, _, _ := strings.Cut(c.fs.Name(), " ")
	switch name {
	case "delivery":
		if c.global.Config != nil {
			return errors.New("delivery does not accept --config; supply explicit --db and --scope")
		}
		return nil
	case "export", "acquire":
		return nil
	}
	if c.global.Config != nil {
		c.configPath = *c.global.Config
	} else {
		path, err := config.DefaultConfigPath()
		if err != nil {
			return err
		}
		c.configPath = path
	}
	switch c.fs.Name() {
	case "subscribe", "status", "tui", "remote login":
		c.cfg, c.configErr = loadConfigOrDefault(c.configPath)
	default:
		c.cfg, c.configErr = loadConfig(c.configPath)
	}
	if name == "remote" {
		return nil
	}
	if c.configErr == nil && c.cfg.Remote.Mode == "cloud" {
		switch name {
		case "status", "doctor":
			return nil
		case "messages":
		default:
			return errors.New("command is not supported in cloud mode; no local SQLite fallback")
		}
	}
	c.maybeNotifyRelease(ctx, append(strings.Fields(c.fs.Name()), c.args...))
	return nil
}

func (a *App) setColorEnabled(format OutputFormat, noColor bool) {
	ansiEnabled = format == FormatText && !noColor && colorAllowedByEnv() && writerIsTTY(a.Stdout)
}

func colorAllowedByEnv() bool {
	return os.Getenv("NO_COLOR") == "" && !strings.EqualFold(os.Getenv("TERM"), "dumb")
}

func writerIsTTY(w io.Writer) bool {
	file, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := file.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func resolveOutputFormat(value string, jsonOut bool) (OutputFormat, error) {
	if jsonOut {
		return FormatJSON, nil
	}
	switch OutputFormat(strings.ToLower(strings.TrimSpace(value))) {
	case "", FormatText:
		return FormatText, nil
	case FormatJSON:
		return FormatJSON, nil
	case FormatLog:
		return FormatLog, nil
	default:
		return "", fmt.Errorf("unsupported format %q: use text, json, or log", value)
	}
}

func (a *App) writeJSON(value any) error {
	enc := json.NewEncoder(a.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(value)
}

func coalesce(primary string, fallback string) string {
	if primary != "" {
		return primary
	}
	return fallback
}
