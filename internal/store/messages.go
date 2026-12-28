package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/store/storedb"
)

func (s *Store) UpsertMessage(ctx context.Context, message Message, mentions []Mention) error {
	_, err := s.upsertMessage(ctx, message, mentions, false, false)
	return err
}

// UpsertMessageByPriority atomically skips updates from a lower-priority source.
func (s *Store) UpsertMessageByPriority(ctx context.Context, message Message, mentions []Mention) (bool, error) {
	return s.upsertMessage(ctx, message, mentions, true, false)
}

func (s *Store) UpsertMessageWithRetention(ctx context.Context, message Message, mentions []Mention) (bool, error) {
	return s.upsertMessage(ctx, message, mentions, false, true)
}

func (s *Store) upsertMessage(ctx context.Context, message Message, mentions []Mention, preserveHigherPriority, enforceRetention bool) (bool, error) {
	dbtx, commit, rollback, err := s.beginMessageTransaction(ctx, true)
	if err != nil {
		return false, err
	}
	defer rollback()
	written, err := upsertMessageInTransaction(ctx, dbtx, storedb.New(dbtx), message, mentions, preserveHigherPriority, enforceRetention)
	if err != nil {
		return false, err
	}
	if !written {
		return false, nil
	}
	if messageDeletesThreadWork(message) {
		if err := retireDeletedThreadWork(ctx, dbtx, message.WorkspaceID, message.ChannelID, message.TS); err != nil {
			return false, err
		}
	}
	if err := commit(); err != nil {
		return false, err
	}
	return written, nil
}

func messageParams(message Message) storedb.UpsertMessageParams {
	return storedb.UpsertMessageParams{
		ChannelID:      message.ChannelID,
		Ts:             message.TS,
		WorkspaceID:    message.WorkspaceID,
		UserID:         dbText(message.UserID),
		Subtype:        dbText(message.Subtype),
		ClientMsgID:    dbText(message.ClientMsgID),
		ThreadTs:       dbText(message.ThreadTS),
		ParentUserID:   dbText(message.ParentUserID),
		Text:           message.Text,
		NormalizedText: message.NormalizedText,
		ReplyCount:     int64(message.ReplyCount),
		LatestReply:    dbText(message.LatestReply),
		EditedTs:       dbText(message.EditedTS),
		DeletedTs:      dbText(message.DeletedTS),
		SourceRank:     int64(message.SourceRank),
		SourceName:     message.SourceName,
		RawJson:        message.RawJSON,
		UpdatedAt:      formatDBTime(message.UpdatedAt),
	}
}

func upsertMessageInTransaction(ctx context.Context, dbtx storedb.DBTX, qtx *storedb.Queries, message Message, mentions []Mention, preserveHigherPriority, enforceRetention bool) (bool, error) {
	key := messageKey(message.ChannelID, message.TS)
	if enforceRetention {
		allowed, err := messageAllowedByRetention(ctx, dbtx, message)
		if err != nil {
			return false, err
		}
		if !allowed {
			return false, nil
		}
	}
	if err := seedPriorObservation(ctx, dbtx, message); err != nil {
		return false, err
	}
	params := messageParams(message)
	// The caller holds BEGIN IMMEDIATE. Compare the row that would actually
	// win, including priority and every projected field, before firing triggers.
	old, err := qtx.GetStoredMessage(ctx, storedb.GetStoredMessageParams{ChannelID: message.ChannelID, Ts: message.TS})
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	changed := true
	if err == nil {
		if old.WorkspaceID != message.WorkspaceID {
			return false, &WorkspaceCollisionError{Entity: "message", ID: key, ExistingWorkspaceID: old.WorkspaceID, WorkspaceID: message.WorkspaceID}
		}
		if preserveHigherPriority && params.SourceRank > old.SourceRank {
			return false, nil
		}
		candidate := params
		candidate.UpdatedAt = old.UpdatedAt
		if candidate.SourceRank > old.SourceRank {
			candidate.SourceRank, candidate.SourceName, candidate.RawJson = old.SourceRank, old.SourceName, old.RawJson
		} else if candidate.SourceName == old.SourceName && candidate.RawJson != old.RawJson && eventContent(old.SourceName, candidate.RawJson) == eventContent(old.SourceName, old.RawJson) {
			candidate.RawJson = old.RawJson
		}
		changed = candidate != storedb.UpsertMessageParams(old)
	}
	if changed {
		rows, err := qtx.UpsertMessage(ctx, params)
		if err != nil {
			return false, err
		}
		if rows == 0 {
			return false, fmt.Errorf("message %q upsert affected no rows", key)
		}
	} else {
		if err := recordReplay(ctx, dbtx, "messages", params.UpdatedAt, message.ChannelID, message.TS); err != nil {
			return false, err
		}
		// Upgraded archives can still lack the head normally seeded by the
		// before-update trigger. Never replace an existing source's head here.
		if _, err := dbtx.ExecContext(ctx, `insert into message_event_heads(channel_id,ts,event_type,source_name,payload_json)
values(?,?,?,?,?) on conflict do nothing`, old.ChannelID, old.Ts, eventType(message), old.SourceName, old.RawJson); err != nil {
			return false, err
		}
	}

	if err := replaceMessageMentions(ctx, dbtx, qtx, message, mentions); err != nil {
		return false, err
	}

	var filesForSearch []MessageFile
	if message.Files != nil {
		existingMedia, err := existingFileMedia(ctx, qtx, message.ChannelID, message.TS)
		if err != nil {
			return false, err
		}
		if err := tombstoneMissingMessageFiles(ctx, dbtx, message, message.Files); err != nil {
			return false, err
		}
		for i, file := range message.Files {
			if file.WorkspaceID == "" {
				file.WorkspaceID = message.WorkspaceID
			}
			if file.ChannelID == "" {
				file.ChannelID = message.ChannelID
			}
			if file.TS == "" {
				file.TS = message.TS
			}
			if file.UserID == "" {
				file.UserID = message.UserID
			}
			if file.UpdatedAt.IsZero() {
				file.UpdatedAt = message.UpdatedAt
			}
			if media, ok := existingMedia[file.FileID]; ok && file.MediaPath == "" {
				file.MediaPath = media.MediaPath
				file.ContentSHA256 = media.ContentSHA256
				file.ContentSize = media.ContentSize
				file.FetchedAt = media.FetchedAt
				file.FetchStatus = media.FetchStatus
				file.FetchError = media.FetchError
			}
			message.Files[i] = file
			params := insertMessageFileParams(file)
			rows, err := qtx.InsertMessageFile(ctx, params)
			if err != nil {
				return false, err
			}
			if rows == 0 {
				if err := recordReplay(ctx, dbtx, "message_files", params.UpdatedAt, file.ChannelID, file.TS, file.FileID); err != nil {
					return false, err
				}
			}
		}
		filesForSearch = message.Files
	} else {
		filesForSearch, err = existingFilesForSearch(ctx, dbtx, message.ChannelID, message.TS)
		if err != nil {
			return false, err
		}
	}

	searchMessage := message
	searchMessage.Files = filesForSearch
	if err := writeMessageFTS(ctx, dbtx, message.ChannelID, message.TS, messageSearchContent(searchMessage)); err != nil {
		return false, err
	}

	if err := recordAbsentChildren(ctx, dbtx, message, message.Files != nil || message.DeletedTS != ""); err != nil {
		return false, err
	}
	if err := appendMessageEvent(ctx, dbtx, qtx, message, formatDBTime(message.UpdatedAt)); err != nil {
		return false, err
	}

	return true, nil
}

func writeMessageFTS(ctx context.Context, writer storedb.DBTX, channelID, ts, content string) error {
	var same bool
	if err := writer.QueryRowContext(ctx, `select exists (
 select 1 from messages m join message_fts f on f.rowid=m.rowid
 where m.channel_id=? and m.ts=? and f.message_key=m.channel_id||'|'||m.ts and f.content=?
)`, channelID, ts, content).Scan(&same); err != nil || same {
		return err
	}
	result, err := writer.ExecContext(ctx, upsertMessageFTSRowSQL, content, channelID, ts)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("message %q search index upsert affected %d rows", messageKey(channelID, ts), rows)
	}
	return nil
}

func (s *Store) MarkMessageDeleted(ctx context.Context, message Message, mentions []Mention) error {
	_, err := s.markMessageDeleted(ctx, message, mentions, false)
	return err
}

func (s *Store) MarkMessageDeletedWithRetention(ctx context.Context, message Message, mentions []Mention) (bool, error) {
	return s.markMessageDeleted(ctx, message, mentions, true)
}

func (s *Store) DeleteMessageBySource(ctx context.Context, workspaceID, channelID, ts, sourceName string) (bool, error) {
	dbtx, commit, rollback, err := s.beginMessageTransaction(ctx, true)
	if err != nil {
		return false, err
	}
	defer rollback()

	var exists bool
	if err := dbtx.QueryRowContext(ctx, `
select exists (
  select 1
  from messages
  where workspace_id = ?
    and channel_id = ?
    and ts = ?
    and source_name = ?
)
`, workspaceID, channelID, ts, sourceName).Scan(&exists); err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	for _, query := range []string{
		`delete from message_events where channel_id = ? and ts = ?`,
		`delete from message_event_heads where channel_id = ? and ts = ?`,
		`delete from message_files where channel_id = ? and ts = ?`,
		`delete from message_mentions where channel_id = ? and ts = ?`,
		`delete from embedding_jobs where channel_id = ? and ts = ?`,
	} {
		if _, err := dbtx.ExecContext(ctx, query, channelID, ts); err != nil {
			return false, err
		}
	}
	if _, err := dbtx.ExecContext(ctx, deleteMessageFTSRowSQL, channelID, ts); err != nil {
		return false, err
	}
	if _, err := dbtx.ExecContext(ctx, `
delete from messages
where workspace_id = ? and channel_id = ? and ts = ? and source_name = ?
`, workspaceID, channelID, ts, sourceName); err != nil {
		return false, err
	}
	if err := retireThreadWork(ctx, dbtx, workspaceID, channelID, ts); err != nil {
		return false, err
	}
	if err := commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) markMessageDeleted(ctx context.Context, message Message, mentions []Mention, enforceRetention bool) (bool, error) {
	key := messageKey(message.ChannelID, message.TS)
	dbtx, commit, rollback, err := s.beginMessageTransaction(ctx, true)
	if err != nil {
		return false, err
	}
	defer rollback()
	if enforceRetention {
		allowed, err := messageAllowedByRetention(ctx, dbtx, message)
		if err != nil {
			return false, err
		}
		if !allowed {
			return false, nil
		}
	}
	qtx := storedb.New(dbtx)
	deleteWins, err := messageDeleteWins(ctx, dbtx, message)
	if err != nil {
		return false, err
	}
	if !deleteWins {
		return false, nil
	}

	if err := seedPriorObservation(ctx, dbtx, message); err != nil {
		return false, err
	}
	updatedAt := formatDBTime(message.UpdatedAt)
	rows, err := qtx.MarkMessageDeleted(ctx, storedb.MarkMessageDeletedParams{
		Deletion:    dbText(message.DeletedTS),
		UpdatedAt:   updatedAt,
		ChannelID:   message.ChannelID,
		Ts:          message.TS,
		WorkspaceID: message.WorkspaceID,
	})
	if err != nil {
		return false, err
	}
	searchMessage := message
	searchMessage.Files = nil
	missing := false
	if rows == 0 {
		_, err := qtx.GetMessageWorkspace(ctx, storedb.GetMessageWorkspaceParams{ChannelID: message.ChannelID, Ts: message.TS})
		missing = errors.Is(err, sql.ErrNoRows)
		if err != nil && !missing {
			return false, err
		}
		if !missing {
			if err := recordReplay(ctx, dbtx, "messages", updatedAt, message.ChannelID, message.TS); err != nil {
				return false, err
			}
		}
	}
	if missing {
		inserted, err := qtx.UpsertMessage(ctx, messageParams(message))
		if err != nil {
			return false, err
		}
		if inserted == 0 {
			if err := rejectMessageWorkspaceCollision(ctx, qtx, message); err != nil {
				return false, err
			}
			return false, fmt.Errorf("message %q upsert affected no rows", key)
		}
	} else {
		normalizedText, err := qtx.GetMessageSearchText(ctx, storedb.GetMessageSearchTextParams{ChannelID: message.ChannelID, Ts: message.TS})
		if err != nil {
			return false, err
		}
		searchMessage.NormalizedText = normalizedText
	}
	if err := writeMessageFTS(ctx, dbtx, message.ChannelID, message.TS, messageSearchContent(searchMessage)); err != nil {
		return false, err
	}
	if missing {
		if err := replaceMessageMentions(ctx, dbtx, qtx, message, mentions); err != nil {
			return false, err
		}
	}
	if _, err := dbtx.ExecContext(ctx, `
update message_files
set deleted_at = ?, deletion_source = ?, deletion_reason = 'parent_message_deleted', updated_at = ?
where channel_id = ? and ts = ? and deleted_at is null
`, updatedAt, message.SourceName, updatedAt, message.ChannelID, message.TS); err != nil {
		return false, err
	}
	if _, err := dbtx.ExecContext(ctx, `
update message_mentions
set deleted_at = ?, deletion_source = ?, deletion_reason = 'parent_message_deleted', updated_at = ?
where channel_id = ? and ts = ? and deleted_at is null
`, updatedAt, message.SourceName, updatedAt, message.ChannelID, message.TS); err != nil {
		return false, err
	}
	if err := recordAbsentChildren(ctx, dbtx, message, true); err != nil {
		return false, err
	}
	if err := appendMessageEvent(ctx, dbtx, qtx, message, updatedAt); err != nil {
		return false, err
	}
	if err := retireDeletedThreadWork(ctx, dbtx, message.WorkspaceID, message.ChannelID, message.TS); err != nil {
		return false, err
	}
	if err := commit(); err != nil {
		return false, err
	}
	return true, nil
}

func messageDeleteWins(ctx context.Context, dbtx storedb.DBTX, message Message) (bool, error) {
	var workspaceID, updatedAt, replay string
	var sourceRank int64
	var deletedTS sql.NullString
	err := dbtx.QueryRowContext(ctx, `
select workspace_id,updated_at, `+ObservationTimeSQL("messages")+`, source_rank, deleted_ts
from messages
where channel_id = ? and ts = ?
`, message.ChannelID, message.TS).Scan(&workspaceID, &updatedAt, &replay, &sourceRank, &deletedTS)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if workspaceID != message.WorkspaceID {
		return false, &WorkspaceCollisionError{Entity: "message", ID: messageKey(message.ChannelID, message.TS), ExistingWorkspaceID: workspaceID, WorkspaceID: message.WorkspaceID}
	}
	incomingUpdatedAt := formatDBTime(message.UpdatedAt)
	comparison := CompareDBTimes(incomingUpdatedAt, LatestDBTime(updatedAt, replay))
	if comparison != 0 {
		return comparison > 0, nil
	}
	if strings.TrimSpace(deletedTS.String) != "" {
		return true, nil
	}
	return int64(message.SourceRank) <= sourceRank, nil
}

func CompareDBTimes(left, right string) int {
	left, right = strings.TrimSpace(left), strings.TrimSpace(right)
	leftTime, leftErr := time.Parse(time.RFC3339Nano, left)
	rightTime, rightErr := time.Parse(time.RFC3339Nano, right)
	if leftErr == nil && rightErr == nil {
		return leftTime.Compare(rightTime)
	}
	return strings.Compare(left, right)
}

func (s *Store) beginMessageTransaction(ctx context.Context, immediate bool) (storedb.DBTX, func() error, func(), error) {
	if !immediate {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, nil, nil, err
		}
		return tx, tx.Commit, func() { _ = tx.Rollback() }, nil
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	if _, err := conn.ExecContext(ctx, "begin immediate"); err != nil {
		_ = conn.Close()
		return nil, nil, nil, err
	}
	done := false
	commit := func() error {
		if _, err := conn.ExecContext(ctx, "commit"); err != nil {
			return err
		}
		done = true
		return conn.Close()
	}
	rollback := func() {
		if !done {
			_, _ = conn.ExecContext(context.Background(), "rollback")
		}
		_ = conn.Close()
	}
	return conn, commit, rollback, nil
}

func rejectMessageWorkspaceCollision(ctx context.Context, q *storedb.Queries, message Message) error {
	existing, err := q.GetMessageWorkspace(ctx, storedb.GetMessageWorkspaceParams{ChannelID: message.ChannelID, Ts: message.TS})
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing != message.WorkspaceID {
		return &WorkspaceCollisionError{Entity: "message", ID: messageKey(message.ChannelID, message.TS), ExistingWorkspaceID: existing, WorkspaceID: message.WorkspaceID}
	}
	return nil
}

func rejectWorkspaceCollision(ctx context.Context, workspaceID, entity, id string, lookup func(context.Context, string) (string, error)) error {
	existing, err := lookup(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing != workspaceID {
		return &WorkspaceCollisionError{Entity: entity, ID: id, ExistingWorkspaceID: existing, WorkspaceID: workspaceID}
	}
	return nil
}

func replaceMessageMentions(ctx context.Context, dbtx storedb.DBTX, qtx *storedb.Queries, message Message, mentions []Mention) error {
	active, err := qtx.ActiveMessageMentions(ctx, storedb.ActiveMessageMentionsParams{ChannelID: message.ChannelID, Ts: message.TS})
	if err != nil {
		return err
	}
	// Use the actual mention primary key. If several labels describe the
	// same target, only the final label needs to be written.
	incoming := make(map[storedb.ActiveMessageMentionsRow]string, len(mentions))
	for _, m := range mentions {
		incoming[storedb.ActiveMessageMentionsRow{MentionType: m.Type, TargetID: m.TargetID}] = m.DisplayText
	}
	now := formatDBTime(message.UpdatedAt)
	for _, m := range active {
		if _, ok := incoming[m]; ok {
			continue
		}
		if err := qtx.TombstoneMessageMention(ctx, storedb.TombstoneMessageMentionParams{
			DeletedAt: dbText(now), DeletionSource: dbText(message.SourceName), UpdatedAt: now, ChannelID: message.ChannelID, Ts: message.TS, MentionType: m.MentionType, TargetID: m.TargetID,
		}); err != nil {
			return err
		}
	}
	for _, m := range mentions {
		key := storedb.ActiveMessageMentionsRow{MentionType: m.Type, TargetID: m.TargetID}
		label, ok := incoming[key]
		if !ok {
			continue
		}
		delete(incoming, key)
		rows, err := qtx.UpsertMessageMention(ctx, storedb.UpsertMessageMentionParams{
			ChannelID: message.ChannelID, Ts: message.TS, MentionType: m.Type, TargetID: m.TargetID, DisplayText: dbText(label), UpdatedAt: now,
		})
		if err != nil {
			return err
		}
		if rows == 0 {
			if err := recordReplay(ctx, dbtx, "message_mentions", now, message.ChannelID, message.TS, m.Type, m.TargetID); err != nil {
				return err
			}
		}
	}
	return nil
}

func tombstoneMissingMessageFiles(ctx context.Context, dbtx storedb.DBTX, message Message, files []MessageFile) error {
	active := make(map[string]struct{}, len(files))
	for _, file := range files {
		active[file.FileID] = struct{}{}
	}
	rows, err := dbtx.QueryContext(ctx, `select file_id from message_files where channel_id = ? and ts = ? and deleted_at is null`, message.ChannelID, message.TS)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var missing []string
	for rows.Next() {
		var fileID string
		if err := rows.Scan(&fileID); err != nil {
			return err
		}
		if _, ok := active[fileID]; !ok {
			missing = append(missing, fileID)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, fileID := range missing {
		if _, err := dbtx.ExecContext(ctx, `
update message_files
set deleted_at = ?, deletion_source = ?, deletion_reason = 'absent_from_authoritative_message_payload', updated_at = ?
where channel_id = ? and ts = ? and file_id = ?
`, formatDBTime(message.UpdatedAt), message.SourceName, formatDBTime(message.UpdatedAt), message.ChannelID, message.TS, fileID); err != nil {
			return err
		}
	}
	return nil
}

func existingFileMedia(ctx context.Context, qtx *storedb.Queries, channelID, ts string) (map[string]MessageFile, error) {
	rows, err := qtx.ListExistingFileMedia(ctx, storedb.ListExistingFileMediaParams{ChannelID: channelID, Ts: ts})
	if err != nil {
		return nil, err
	}
	out := map[string]MessageFile{}
	for _, row := range rows {
		out[row.FileID] = MessageFile{
			FileID:        row.FileID,
			MediaPath:     row.MediaPath,
			ContentSHA256: row.ContentSha256,
			ContentSize:   row.ContentSize,
			FetchedAt:     row.FetchedAt,
			FetchStatus:   row.FetchStatus,
			FetchError:    row.FetchError,
		}
	}
	return out, nil
}

func existingFilesForSearch(ctx context.Context, q storedb.DBTX, channelID, ts string) ([]MessageFile, error) {
	rows, err := q.QueryContext(ctx, `
select file_id, name, title, plain_text, preview_plain_text
from message_files
where channel_id = ? and ts = ? and deleted_at is null
`, channelID, ts)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	files := []MessageFile{}
	for rows.Next() {
		var file MessageFile
		if err := rows.Scan(&file.FileID, &file.Name, &file.Title, &file.PlainText, &file.PreviewPlainText); err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, rows.Err()
}

func insertMessageFileParams(file MessageFile) storedb.InsertMessageFileParams {
	return storedb.InsertMessageFileParams{
		WorkspaceID:        file.WorkspaceID,
		ChannelID:          file.ChannelID,
		Ts:                 file.TS,
		FileID:             file.FileID,
		UserID:             dbText(file.UserID),
		Name:               file.Name,
		Title:              file.Title,
		Mimetype:           dbText(file.Mimetype),
		Filetype:           dbText(file.Filetype),
		PrettyType:         dbText(file.PrettyType),
		Mode:               dbText(file.Mode),
		Size:               file.Size,
		UrlPrivate:         dbText(file.URLPrivate),
		UrlPrivateDownload: dbText(file.URLPrivateDownload),
		Permalink:          dbText(file.Permalink),
		IsPublic:           boolInt(file.IsPublic),
		PlainText:          file.PlainText,
		PreviewPlainText:   file.PreviewPlainText,
		MediaPath:          dbText(file.MediaPath),
		ContentSha256:      dbText(file.ContentSHA256),
		ContentSize:        file.ContentSize,
		FetchedAt:          dbText(file.FetchedAt),
		FetchStatus:        file.FetchStatus,
		FetchError:         file.FetchError,
		RawJson:            file.RawJSON,
		UpdatedAt:          formatDBTime(file.UpdatedAt),
	}
}

func eventType(message Message) string {
	switch {
	case message.DeletedTS != "":
		return "message_deleted"
	case message.EditedTS != "":
		return "message_changed"
	default:
		return "message"
	}
}

// An older writer can advance the live message without advancing the
// private observation. Recover it before the upsert replaces that evidence.
func seedPriorObservation(ctx context.Context, dbtx storedb.DBTX, m Message) error {
	var old Message
	var observed string
	err := dbtx.QueryRowContext(ctx, `
select source_name,raw_json,coalesce(edited_ts,''),coalesce(deleted_ts,''),updated_at from messages m
where channel_id=? and ts=? and workspace_id=?
  and source_name in ('api-bot','api-user','desktop-indexeddb')
and not exists (select 1 from message_event_observations o
  where o.channel_id=m.channel_id and o.ts=m.ts and o.source_name=m.source_name
    and rtrim(o.observed_at,'Z') >= rtrim(m.updated_at,'Z'))`, m.ChannelID, m.TS, m.WorkspaceID).Scan(&old.SourceName, &old.RawJSON, &old.EditedTS, &old.DeletedTS, &observed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if old.DeletedTS != "" {
		// MarkMessageDeleted leaves the old source on the message. Respect
		// an attributed deletion, but do not suppress a reappearance after
		// an older writer updated the tombstone without recording an event.
		if m.DeletedTS != "" {
			return nil
		}
		var recorded bool
		if err := dbtx.QueryRowContext(ctx, `
select exists(
  select 1 from message_event_observations
  where channel_id=? and ts=? and event_type='message_deleted' and observed_at=?
  union all
  select 1 from message_events
  where channel_id=? and ts=? and event_type='message_deleted' and created_at=?
)`, m.ChannelID, m.TS, observed, m.ChannelID, m.TS, observed).Scan(&recorded); err != nil {
			return err
		}
		if recorded {
			return nil
		}
		return saveEventObservation(ctx, dbtx, m.ChannelID, m.TS, old.SourceName, "", observed, [sha256.Size]byte{}, false)
	}
	old.ChannelID, old.TS = m.ChannelID, m.TS
	digest := sha256.Sum256([]byte(eventContent(old.SourceName, old.RawJSON)))
	return seedCanonicalObservation(ctx, dbtx, old, eventType(old), observed, digest, false)
}

func seedCanonicalObservation(ctx context.Context, dbtx storedb.DBTX, m Message, kind, observed string, digest [sha256.Size]byte, selected bool) error {
	latest, err := storedb.New(dbtx).GetLatestMessageEvent(ctx, storedb.GetLatestMessageEventParams{
		ChannelID: m.ChannelID, Ts: m.TS, SourceName: m.SourceName,
	})
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && (latest.ID != latest.LastID || latest.EventType != kind || sha256.Sum256([]byte(eventContent(m.SourceName, latest.PayloadJson))) != digest) {
		// Neither conflicting legacy baseline proves the next row is a replay.
		kind = ""
	}
	return saveEventObservation(ctx, dbtx, m.ChannelID, m.TS, m.SourceName, kind, observed, digest, selected)
}

func repeatedMessageEvent(ctx context.Context, dbtx storedb.DBTX, qtx *storedb.Queries, message Message, digest [sha256.Size]byte) (bool, error) {
	same := func(head string) bool {
		return head == message.RawJSON || sha256.Sum256([]byte(eventContent(message.SourceName, head))) == digest
	}
	var kind string
	var saved []byte
	err := dbtx.QueryRowContext(ctx, `
select event_type,content_hash from message_event_observations
where channel_id=? and ts=? and source_name=?`, message.ChannelID, message.TS, message.SourceName).Scan(&kind, &saved)
	if err == nil {
		if kind != eventType(message) {
			return false, nil
		}
		if bytes.Equal(saved, digest[:]) {
			return true, nil
		}
		// A pre-upgrade observation included generated block IDs. Trust a
		// matching head only if it also proves the exact previous digest.
		head, err := qtx.GetMessageEventHead(ctx, storedb.GetMessageEventHeadParams{
			ChannelID: message.ChannelID, Ts: message.TS, EventType: kind, SourceName: message.SourceName,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		legacy := sha256.Sum256([]byte(normalizedEventContent(message.SourceName, head, false)))
		return bytes.Equal(saved, legacy[:]) && same(head), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	latest, err := qtx.GetLatestMessageEvent(ctx, storedb.GetLatestMessageEventParams{
		ChannelID: message.ChannelID, Ts: message.TS, SourceName: message.SourceName,
	})
	if err == nil {
		return latest.ID == latest.LastID && latest.EventType == eventType(message) && same(latest.PayloadJson), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("read latest message event: %w", err)
	}
	head, err := qtx.GetMessageEventHead(ctx, storedb.GetMessageEventHeadParams{
		ChannelID: message.ChannelID, Ts: message.TS, EventType: eventType(message), SourceName: message.SourceName,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read message event head: %w", err)
	}
	return same(head), nil
}

// Preserve the latest local observation even when a repeat has no event
// row. A different source can own messages by the next share merge.
func saveEventObservation(ctx context.Context, dbtx storedb.DBTX, channel, ts, source, kind, observed string, digest [sha256.Size]byte, local bool) error {
	_, err := dbtx.ExecContext(ctx, `
insert into message_event_observations(channel_id,ts,source_name,event_type,observed_at,content_hash)
select channel_id,ts,?,?,?,? from messages where channel_id=? and ts=?
on conflict(channel_id,ts,source_name) do update set
  event_type=excluded.event_type,observed_at=excluded.observed_at,content_hash=excluded.content_hash
where (? or rtrim(excluded.observed_at,'Z') >= rtrim(message_event_observations.observed_at,'Z'))
 and (event_type,observed_at,content_hash) is not (excluded.event_type,excluded.observed_at,excluded.content_hash)`,
		source, kind, observed, digest[:], channel, ts, local)
	return err
}

func appendMessageEvent(ctx context.Context, dbtx storedb.DBTX, qtx *storedb.Queries, message Message, createdAt string) error {
	typeName := eventType(message)
	if slackEventSource(message.SourceName) {
		digest := sha256.Sum256([]byte(eventContent(message.SourceName, message.RawJSON)))
		repeat, err := repeatedMessageEvent(ctx, dbtx, qtx, message, digest)
		if err != nil {
			return err
		}
		if err := saveEventObservation(ctx, dbtx, message.ChannelID, message.TS, message.SourceName, typeName, createdAt, digest, true); err != nil {
			return err
		}
		if repeat {
			return nil
		}
	} else {
		head, err := qtx.GetMessageEventHead(ctx, storedb.GetMessageEventHeadParams{
			ChannelID:  message.ChannelID,
			Ts:         message.TS,
			EventType:  typeName,
			SourceName: message.SourceName,
		})
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read message event head: %w", err)
		}
		if err == nil && head == message.RawJSON {
			return nil
		}
	}
	if err := qtx.InsertMessageEvent(ctx, storedb.InsertMessageEventParams{
		ChannelID:   message.ChannelID,
		Ts:          message.TS,
		EventType:   typeName,
		SourceName:  message.SourceName,
		PayloadJson: message.RawJSON,
		CreatedAt:   createdAt,
	}); err != nil {
		return err
	}
	if err := qtx.UpsertMessageEventHead(ctx, storedb.UpsertMessageEventHeadParams{
		ChannelID:   message.ChannelID,
		Ts:          message.TS,
		EventType:   typeName,
		SourceName:  message.SourceName,
		PayloadJson: message.RawJSON,
	}); err != nil {
		return fmt.Errorf("update message event head: %w", err)
	}
	return nil
}

func messageKey(channelID string, ts string) string {
	return strings.TrimSpace(channelID) + "|" + strings.TrimSpace(ts)
}

func messageSearchContent(message Message) string {
	parts := []string{message.NormalizedText}
	for _, file := range message.Files {
		parts = append(parts, file.Name, file.Title, file.PlainText, file.PreviewPlainText)
	}
	filtered := parts[:0]
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			filtered = append(filtered, value)
		}
	}
	return strings.Join(filtered, " ")
}
