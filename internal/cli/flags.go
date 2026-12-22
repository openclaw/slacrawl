package cli

import (
	"context"
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/kong"
)

type slacrawlRootArgs struct {
	Config  *string `help:"Config path."`
	Format  string  `default:"text" help:"Output format: text, json, or log."`
	JSON    bool    `name:"json" help:"Compatibility alias for --format json."`
	NoColor bool    `name:"no-color" help:"Disable ANSI color in text output."`
	Version bool    `name:"version" help:"Print version."`
}

// Empty strings never clear a slacrawl option. Add only documented exceptions,
// keyed by full command path and option name.
var allowEmpty = map[string]bool{}

type options map[string]bool // true for switches that do not consume the next token

func (c *command) rootParser() (*kong.Kong, options, error) {
	parser, err := kong.New(&c.global, kong.Name("slacrawl"), kong.NoDefaultHelp(),
		kong.Writers(c.Stdout, c.Stderr), kong.Exit(func(int) {}))
	if err != nil {
		return nil, nil, err
	}
	opts := options{}
	for _, f := range parser.Model.Flags {
		opts[f.Name] = f.IsBool()
	}
	return parser, opts, nil
}

func isHelp(arg string) bool {
	return arg == "--help" || arg == "-h" || arg == "-help" || arg == "--h"
}

func (c *command) parseRoot(args []string) ([]string, error) {
	parser, opts, err := c.rootParser()
	if err != nil {
		return nil, err
	}
	// Find help before any parser can consume it as a value.
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if isHelp(arg) {
			c.help = true
			return opts.helpPath("", args), nil
		}
	}
	flags, rest, err := opts.split("slacrawl", args)
	if err != nil {
		return nil, err
	}
	if _, err := parser.Parse(flags); err != nil {
		return nil, err
	}
	if len(rest) > 0 && rest[0] == "help" {
		c.help = true
		rest = rest[1:]
	}
	return rest, nil
}

// Match one level at a time so an option value such as --filename fetch
// never selects a subcommand. Ignore malformed flags on the help path.
func (opts options) helpPath(parent string, args []string) []string {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-") {
			name, _, attached := strings.Cut(strings.TrimLeft(arg, "-"), "=")
			if b, ok := opts[name]; ok && !b && !attached && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
			continue
		}
		name := arg
		if parent != "" {
			name = parent + " " + arg
		}
		if commands[name] != nil || groupHelp[name] != "" {
			return args[i:]
		}
	}
	return nil
}

func needsValue(command, name string) error {
	if name == "channel" && command != "acquire" {
		return fmt.Errorf("--channel needs a value. Omit it to include all channels")
	}
	return fmt.Errorf("--%s needs a value. Supply --%s=value or omit the option if it is optional", name, name)
}

// Validate every occurrence, including duplicates, before parsing can replace
// an earlier value or apply a default. Keep literal arguments after -- intact.
func (opts options) split(command string, args []string) (flags, positional []string, err error) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			if command == "slacrawl" && i+1 < len(args) {
				return nil, nil, fmt.Errorf("put the command before --")
			}
			// Once SQL has started, -- is part of the query (a line comment).
			if command == "sql" && len(positional) != 0 {
				positional = append(positional, arg)
			}
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			if command == "slacrawl" {
				return flags, args[i:], nil
			}
			positional = append(positional, arg)
			continue
		}
		name, value, attached := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		boolean, known := opts[name]
		if !known && command == "sql" {
			// SQL expressions can start with a minus sign or a line comment.
			positional = append(positional, arg)
			continue
		}
		if !known {
			return nil, nil, fmt.Errorf("flag provided but not defined: -%s", name)
		}
		flags = append(flags, arg)
		if !attached {
			if boolean {
				continue
			}
			i++
			if i == len(args) {
				return nil, nil, needsValue(command, name)
			}
			if strings.HasPrefix(args[i], "-") {
				return nil, nil, fmt.Errorf("--%s needs a value. Use --%s=value for a leading dash or put positional arguments after --", name, name)
			}
			value = args[i]
			flags = append(flags, value)
		}
		if strings.TrimSpace(value) == "" && !(value == "" && allowEmpty[command+" --"+name]) {
			return nil, nil, needsValue(command, name)
		}
	}
	return flags, positional, nil
}

func flagOptions(fs *flag.FlagSet) options {
	opts := options{}
	fs.VisitAll(func(f *flag.Flag) {
		b, ok := f.Value.(interface{ IsBoolFlag() bool })
		opts[f.Name] = ok && b.IsBoolFlag()
	})
	return opts
}

func (c *command) parse(ctx context.Context) error {
	fs := c.fs
	if c.help {
		return flag.ErrHelp
	}
	flags, positional, err := flagOptions(fs).split(fs.Name(), c.args)
	if err != nil {
		return err
	}
	for _, arg := range positional {
		if strings.TrimSpace(arg) == "" {
			return fmt.Errorf("%s needs a nonblank positional argument", fs.Name())
		}
	}
	if err := fs.Parse(append(append(flags, "--"), positional...)); err != nil {
		return err
	}
	switch fs.Name() {
	case "search":
		if fs.NArg() == 0 {
			return fmt.Errorf("search query required")
		}
	case "sql":
		// With no query, SQL reads stdin.
	case "import":
		if fs.NArg() != 1 {
			return fmt.Errorf("import requires exactly one path argument")
		}
	case "completion":
		if fs.NArg() != 1 {
			return fmt.Errorf("completion shell required: bash or zsh")
		}
	case "subscribe":
		if fs.NArg() > 1 {
			return fmt.Errorf("subscribe takes at most one remote")
		}
	case "users", "channels":
		if fs.NArg() > 1 {
			return fmt.Errorf("%s accepts at most one positional argument", fs.Name())
		}
	default:
		if fs.NArg() != 0 {
			return fmt.Errorf("%s takes no positional arguments", fs.Name())
		}
	}
	return c.prepare(ctx)
}

func (c *command) channelList(name, usage string) *[]string {
	var channels []string
	c.fs.Func(name, usage, func(value string) error {
		channels = nil
		for part := range strings.SplitSeq(value, ",") {
			if item := strings.TrimSpace(part); item != "" {
				channels = append(channels, item)
			}
		}
		if len(channels) == 0 {
			return fmt.Errorf("--%s needs at least one channel. Omit it to use the configured scope", name)
		}
		return nil
	})
	return &channels
}

func mergeStringSlices(values ...[]string) []string {
	seen := map[string]struct{}{}
	out := []string{}
	for _, list := range values {
		for _, value := range list {
			value = strings.TrimSpace(value)
			if value == "" {
				continue
			}
			key := strings.ToLower(strings.TrimPrefix(value, "#"))
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, value)
		}
	}
	return out
}

func normalizeSinceTimestamp(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	if timestamp, err := strconv.ParseFloat(value, 64); err == nil && !math.IsNaN(timestamp) && !math.IsInf(timestamp, 0) {
		return value, nil
	}
	if parsed, err := time.Parse(time.RFC3339, value); err == nil {
		return fmt.Sprintf("%d.%06d", parsed.Unix(), parsed.Nanosecond()/1000), nil
	}
	return "", fmt.Errorf("--since must be a slack timestamp or an RFC3339 time, got %q", value)
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	wasSet := false
	fs.Visit(func(candidate *flag.Flag) {
		if candidate.Name == name {
			wasSet = true
		}
	})
	return wasSet
}

func isValidChannelKind(kind string) bool {
	switch kind {
	case "im", "mpim", "public_channel", "private_channel":
		return true
	default:
		return false
	}
}

func normalizeChannelKind(kind string) string {
	switch strings.TrimSpace(kind) {
	case "public":
		return "public_channel"
	case "private":
		return "private_channel"
	default:
		return strings.TrimSpace(kind)
	}
}
