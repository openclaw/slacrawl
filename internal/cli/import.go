package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/slack-go/slack"

	"github.com/openclaw/slacrawl/internal/admission"
	"github.com/openclaw/slacrawl/internal/config"
	"github.com/openclaw/slacrawl/internal/importer"
	"github.com/openclaw/slacrawl/internal/search"
	"github.com/openclaw/slacrawl/internal/slackapi"
	"github.com/openclaw/slacrawl/internal/store"
)

const (
	slackExportSourceName      = "slack-export"
	slackExportSourceRank      = 2
	importMessageBatchSize     = 500
	importCollisionLookupChunk = 499
)

type ImportReport struct {
	OmittedDM int           `json:"omitted_dm,omitempty"`
	Workspace string        `json:"workspace"`
	Users     int           `json:"users"`
	Channels  int           `json:"channels"`
	DMs       int           `json:"dms"`
	MPIMs     int           `json:"mpims"`
	Messages  int           `json:"messages"`
	Skipped   int           `json:"skipped"`
	DryRun    bool          `json:"dry_run"`
	Elapsed   time.Duration `json:"elapsed"`
}

type importChannelProgress struct {
	ID       string
	Name     string
	Kind     string
	Messages int
	Skipped  int
}

func (a *App) runImport(ctx context.Context, args []string) error {
	configPath := a.configPath
	if strings.TrimSpace(configPath) == "" {
		path, err := config.DefaultConfigPath()
		if err != nil {
			return err
		}
		configPath = path
	}

	defaultFormat := a.outputFormat
	if defaultFormat == "" {
		defaultFormat = FormatText
	}

	fs := flag.NewFlagSet("import", flag.ContinueOnError)
	workspace := fs.String("workspace", "", "workspace id")
	dryRun := fs.Bool("dry-run", false, "walk and count without writing")
	force := fs.Bool("force", false, "overwrite existing slack-export rows at the same rank")
	formatValue := fs.String("format", string(defaultFormat), "output format: text|json|log")
	parseArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		parseArgs = append([]string{}, args[1:]...)
		parseArgs = append(parseArgs, args[0])
	}
	if err := a.parseCommandFlags(fs, parseArgs); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("import requires exactly one path argument")
	}
	if strings.TrimSpace(*workspace) == "" {
		return errors.New("import requires --workspace")
	}

	format, err := resolveOutputFormat(*formatValue, false)
	if err != nil {
		return err
	}

	cfg, err := loadConfig(configPath)
	if err != nil {
		return err
	}

	ex, err := importer.Open(fs.Arg(0))
	if err != nil {
		return err
	}
	defer func() { _ = ex.Close() }()
	started := time.Now().UTC()
	workspaceID := strings.TrimSpace(*workspace)
	policy := admission.FromConfig(cfg.Sync.IncludeDMs)
	plan, err := ex.Prepare(workspaceID, policy)
	if err != nil {
		return err
	}
	var st *store.Store
	// Strict all-excluded imports do not initialize an archive or runtime paths.
	if policy != admission.Exclude || len(plan.Channels()) > 0 {
		if *dryRun {
			if _, err := os.Stat(cfg.DBPath); err == nil {
				st, err = store.OpenReadOnly(cfg.DBPath)
				if err != nil {
					return err
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		} else {
			st, err = a.openStore(cfg)
			if err != nil {
				return err
			}
		}
		defer func() { _ = st.Close() }()
	}
	if err := validateImportMessageKeys(ctx, st, plan, workspaceID); err != nil {
		return err
	}
	report, progress, err := runImportExecution(ctx, st, plan, workspaceID, *dryRun, *force)
	if err != nil {
		return err
	}
	report.Elapsed = time.Since(started)

	if format == FormatText {
		return a.writeImportText(report, progress)
	}
	return a.writeOutput("Import", report, format, true)
}

func runImportExecution(ctx context.Context, st *store.Store, plan *importer.Prepared, workspaceID string, dryRun, force bool) (ImportReport, []importChannelProgress, error) {
	if err := validateImportCatalogOwnership(ctx, st, plan, workspaceID); err != nil {
		return ImportReport{}, nil, err
	}
	now := time.Now().UTC()
	report := ImportReport{Workspace: workspaceID, DryRun: dryRun, Users: len(plan.Users()), OmittedDM: plan.OmittedDM()}
	channels := plan.Channels()
	for _, channel := range channels {
		switch channel.Kind {
		case "im":
			report.DMs++
		case "mpim":
			report.MPIMs++
		default:
			report.Channels++
		}
	}
	if !dryRun && st != nil {
		if err := st.UpsertWorkspace(ctx, store.Workspace{ID: workspaceID, Name: workspaceID, RawJSON: store.MarshalRaw(map[string]any{"id": workspaceID, "source": slackExportSourceName}), UpdatedAt: now}); err != nil {
			return ImportReport{}, nil, err
		}
		for _, user := range plan.Users() {
			if err := st.UpsertUser(ctx, slackapi.ToStoreUser(workspaceID, user, now)); err != nil {
				return ImportReport{}, nil, err
			}
		}
		for _, channel := range channels {
			if err := st.UpsertChannel(ctx, toStoreChannel(workspaceID, channel, now)); err != nil {
				return ImportReport{}, nil, err
			}
		}
	}
	progress := make([]importChannelProgress, 0, len(channels))
	for index, channel := range channels {
		row := importChannelProgress{ID: channel.ID, Name: channel.Name, Kind: channel.Kind}
		batch := store.WriteBatch{Messages: make([]store.MessageWrite, 0, importMessageBatchSize)}
		for env, iterErr := range plan.Messages(index) {
			if iterErr != nil {
				return ImportReport{}, nil, iterErr
			}
			if err := ctx.Err(); err != nil {
				return ImportReport{}, nil, err
			}
			message, mentions, ok := toStoreMessage(workspaceID, channel.ID, env.Raw, now)
			skip := !ok
			if ok {
				var err error
				skip, err = shouldSkipMessage(ctx, st, message.WorkspaceID, message.ChannelID, message.TS, force)
				if err != nil {
					return ImportReport{}, nil, err
				}
			}
			if skip {
				row.Skipped++
				report.Skipped++
				continue
			}
			row.Messages++
			report.Messages++
			if dryRun {
				continue
			}
			batch.Messages = append(batch.Messages, store.MessageWrite{Message: message, Mentions: mentions})
			if len(batch.Messages) == importMessageBatchSize {
				if _, err := st.ApplyWriteBatch(ctx, batch); err != nil {
					return ImportReport{}, nil, err
				}
				batch.Messages = batch.Messages[:0]
			}
		}
		if len(batch.Messages) > 0 {
			if _, err := st.ApplyWriteBatch(ctx, batch); err != nil {
				return ImportReport{}, nil, err
			}
		}
		progress = append(progress, row)
	}
	return report, progress, nil
}

func validateImportCatalogOwnership(ctx context.Context, st *store.Store, plan *importer.Prepared, workspaceID string) error {
	if st == nil {
		return nil
	}
	// Metadata-only collisions must fail before workspace or roster writes, even
	// without matching message keys. Dry-run checks the same retained identities.
	check := func(id string, lookup func(context.Context, string) (string, error)) error {
		existing, err := lookup(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if existing != workspaceID {
			return errors.New("import catalog identity belongs to another workspace")
		}
		return nil
	}
	for _, channel := range plan.Channels() {
		if err := check(channel.ID, st.ChannelWorkspaceID); err != nil {
			return err
		}
	}
	for _, user := range plan.Users() {
		if err := check(user.ID, st.UserWorkspaceID); err != nil {
			return err
		}
	}
	return nil
}

func validateImportMessageKeys(ctx context.Context, st *store.Store, plan *importer.Prepared, workspaceID string) error {
	// This first body pass validates raw identity before timestamp/priority skips,
	// chooses the locator once, and checks collisions before archive row writes.
	timestamps := make([]string, 0, importCollisionLookupChunk)
	channelID := ""
	flush := func() error {
		err := rejectCrossWorkspaceMessageCollisions(ctx, st, workspaceID, channelID, timestamps)
		timestamps = timestamps[:0]
		return err
	}
	err := plan.Scan(ctx, func(channel importer.ChannelInfo, env importer.MessageEnvelope) error {
		if channel.ID != channelID {
			if err := flush(); err != nil {
				return err
			}
			channelID = channel.ID
		}
		if ts := stringValue(env.Raw["ts"]); ts != "" {
			timestamps = append(timestamps, ts)
		}
		if len(timestamps) == importCollisionLookupChunk {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	return nil
}

func rejectCrossWorkspaceMessageCollisions(ctx context.Context, st *store.Store, workspaceID, channelID string, timestamps []string) error {
	if st == nil {
		return nil
	}
	for start := 0; start < len(timestamps); start += importCollisionLookupChunk {
		end := min(start+importCollisionLookupChunk, len(timestamps))
		chunk := timestamps[start:end]
		args := make([]any, 0, len(chunk)+1)
		args = append(args, channelID)
		for _, ts := range chunk {
			args = append(args, ts)
		}
		query := `
select ts, workspace_id
from messages
where channel_id = ? and ts in (` + strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",") + `)
`
		rows, err := st.DB().QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		existing := make(map[string]string, len(chunk))
		for rows.Next() {
			var ts, existingWorkspaceID string
			if err := rows.Scan(&ts, &existingWorkspaceID); err != nil {
				_ = rows.Close()
				return err
			}
			existing[ts] = existingWorkspaceID
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, ts := range chunk {
			if existingWorkspaceID, ok := existing[ts]; ok && existingWorkspaceID != workspaceID {
				return errors.New("import message already exists in another workspace; cross-workspace channel/timestamp collisions are not supported")
			}
		}
	}
	return nil
}

func shouldSkipMessage(ctx context.Context, st *store.Store, workspaceID, channelID, ts string, force bool) (bool, error) {
	if st == nil {
		return false, nil
	}
	rank, source, exists, err := existingMessageSource(ctx, st, workspaceID, channelID, ts)
	if err != nil {
		return false, err
	}
	if !exists {
		if err := rejectCrossWorkspaceMessageCollision(ctx, st, workspaceID, channelID, ts); err != nil {
			return false, err
		}
		return false, nil
	}
	if rank < slackExportSourceRank {
		return true, nil
	}
	if rank > slackExportSourceRank {
		return false, nil
	}
	if source == slackExportSourceName && force {
		return false, nil
	}
	return true, nil
}

func rejectCrossWorkspaceMessageCollision(ctx context.Context, st *store.Store, workspaceID, channelID, ts string) error {
	otherWorkspace, collision, err := existingMessageWorkspace(ctx, st, channelID, ts)
	if err != nil {
		return err
	}
	if collision && otherWorkspace != workspaceID {
		return errors.New("import message already exists in another workspace; cross-workspace channel/timestamp collisions are not supported")
	}
	return nil
}

func existingMessageWorkspace(ctx context.Context, st *store.Store, channelID, ts string) (string, bool, error) {
	var workspaceID string
	err := st.DB().QueryRowContext(ctx, `
select workspace_id
from messages
where channel_id = ? and ts = ?
`, channelID, ts).Scan(&workspaceID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return workspaceID, true, nil
}

func existingMessageSource(ctx context.Context, st *store.Store, workspaceID, channelID, ts string) (int, string, bool, error) {
	var rank int
	var source string
	err := st.DB().QueryRowContext(ctx, `
select source_rank, source_name
from messages
where workspace_id = ? and channel_id = ? and ts = ?
`, workspaceID, channelID, ts).Scan(&rank, &source)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, err
	}
	return rank, source, true, nil
}

func toStoreChannel(workspaceID string, channel importer.ChannelInfo, now time.Time) store.Channel {
	return store.Channel{
		ID:          channel.ID,
		WorkspaceID: workspaceID,
		Name:        channel.Name,
		Kind:        toStoreChannelKind(channel.Kind),
		IsPrivate:   channel.IsPrivate,
		RawJSON:     string(channel.RawJSON),
		UpdatedAt:   now,
	}
}

func toStoreChannelKind(kind string) string {
	switch kind {
	case "public":
		return "public_channel"
	case "private":
		return "private_channel"
	default:
		return kind
	}
}

func toStoreMessage(workspaceID, channelID string, raw map[string]any, now time.Time) (store.Message, []store.Mention, bool) {
	ts := stringValue(raw["ts"])
	if ts == "" {
		return store.Message{}, nil, false
	}
	text := rawStringValue(raw["text"])
	subtype := stringValue(raw["subtype"])
	if subtype == "" {
		if messageType := stringValue(raw["type"]); messageType != "" && messageType != "message" {
			subtype = messageType
		}
	}
	editedTS := editedTimestamp(raw["edited"])
	var message slack.Message
	if body, err := json.Marshal(raw); err == nil {
		_ = json.Unmarshal(body, &message)
	}
	message.Channel = channelID
	message.Timestamp = ts
	message.User = stringValue(raw["user"])
	message.SubType = subtype
	message.ClientMsgID = stringValue(raw["client_msg_id"])
	message.ThreadTimestamp = stringValue(raw["thread_ts"])
	message.ParentUserId = stringValue(raw["parent_user_id"])
	message.Text = text
	message.ReplyCount = intValue(raw["reply_count"])
	message.LatestReply = stringValue(raw["latest_reply"])
	message.DeletedTimestamp = stringValue(raw["deleted_ts"])
	if message.Type == "" {
		message.Type = stringValue(raw["type"])
	}
	if message.Type == "" {
		message.Type = "message"
	}
	if editedTS != "" {
		message.Edited = &slack.Edited{Timestamp: editedTS}
	}
	message.Files = slackFilesFromRaw(raw["files"])
	normalizedText := search.NormalizeMessageWithRawPayload(message, []any{raw["blocks"], raw["attachments"]})

	return store.Message{
		ChannelID:      channelID,
		TS:             ts,
		WorkspaceID:    workspaceID,
		UserID:         message.User,
		Subtype:        message.SubType,
		ClientMsgID:    message.ClientMsgID,
		ThreadTS:       message.ThreadTimestamp,
		ParentUserID:   message.ParentUserId,
		Text:           text,
		NormalizedText: normalizedText,
		ReplyCount:     message.ReplyCount,
		LatestReply:    message.LatestReply,
		EditedTS:       editedTS,
		DeletedTS:      message.DeletedTimestamp,
		SourceRank:     slackExportSourceRank,
		SourceName:     slackExportSourceName,
		RawJSON:        store.MarshalRaw(raw),
		UpdatedAt:      now,
		Files:          slackapi.ToStoreFiles(workspaceID, message, now),
	}, search.ExtractMentions(text), true
}

func slackFilesFromRaw(value any) []slack.File {
	if value == nil {
		return nil
	}
	body, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	var files []slack.File
	if err := json.Unmarshal(body, &files); err != nil {
		return nil
	}
	return files
}

func editedTimestamp(value any) string {
	edited, ok := value.(map[string]any)
	if !ok {
		return ""
	}
	return stringValue(edited["ts"])
}

func stringValue(value any) string {
	s, ok := value.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func rawStringValue(value any) string {
	s, ok := value.(string)
	if !ok {
		return ""
	}
	return s
}

func intValue(value any) int {
	switch v := value.(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	case string:
		parsed, err := strconv.Atoi(strings.TrimSpace(v))
		if err == nil {
			return parsed
		}
	}
	return 0
}

func (a *App) writeImportText(report ImportReport, progress []importChannelProgress) error {
	if report.OmittedDM > 0 {
		if _, err := fmt.Fprintf(a.Stdout, "Completed with omissions: %d DM conversations excluded.\n", report.OmittedDM); err != nil {
			return err
		}
	}
	var b strings.Builder
	writeBanner(&b, "Import")

	fmt.Fprintf(&b, "Workspace: %s\n", report.Workspace)
	fmt.Fprintf(&b, "Dry run:   %t\n\n", report.DryRun)

	b.WriteString("Per-channel messages\n")
	b.WriteString("channel              kind          imported  skipped\n")
	b.WriteString("-------------------- ------------ --------- --------\n")
	for _, row := range progress {
		fmt.Fprintf(&b, "%-20s %-12s %9d %8d\n", row.Name, row.Kind, row.Messages, row.Skipped)
	}

	b.WriteString("\nTotals\n")
	fmt.Fprintf(&b, "users:    %d\n", report.Users)
	fmt.Fprintf(&b, "channels: %d\n", report.Channels)
	fmt.Fprintf(&b, "dms:      %d\n", report.DMs)
	fmt.Fprintf(&b, "mpims:    %d\n", report.MPIMs)
	fmt.Fprintf(&b, "messages: %d\n", report.Messages)
	fmt.Fprintf(&b, "skipped:  %d\n", report.Skipped)
	fmt.Fprintf(&b, "elapsed:  %s\n", report.Elapsed)

	_, err := io.WriteString(a.Stdout, b.String())
	return err
}
