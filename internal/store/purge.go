package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/store/storedb"
)

const (
	purgeMessageKeysTable     = "temp.slacrawl_purge_message_keys"
	purgeMessageEventIDsTable = "temp.slacrawl_purge_message_event_ids"
)

const (
	retentionFloorSource     = "retention"
	retentionFloorEntityType = "channel_floor"
	retentionScopeEntityType = "workspace_floor"
	retentionSeedEntityType  = "channel_seed"
	timestampedDraftSQL      = `
instr(substr(ts, 7), ':') > 1
and substr(ts, 7, instr(substr(ts, 7), ':') - 1) not glob '*[^0-9.]*'
and cast(substr(ts, 7, instr(substr(ts, 7), ':') - 1) as real) >= 1000000000`
)

type PurgeOptions struct {
	Before            time.Time
	WorkspaceID       string
	Delete            bool
	RequireNoMedia    bool
	KeepMessageEvents int
}

type PurgeMedia struct {
	Path string
	Size int64
}

type PurgeReport struct {
	Messages               int64
	MessageEvents          int64
	CompactedMessageEvents int64
	MessageFiles           int64
	Mentions               int64
	EmbeddingJobs          int64
	FTSEntries             int64
	Media                  []PurgeMedia
}

func (s *Store) PurgeMessages(ctx context.Context, opts PurgeOptions) (PurgeReport, error) {
	if opts.Before.IsZero() {
		return PurgeReport{}, errors.New("purge cutoff is required")
	}
	if opts.KeepMessageEvents < 0 {
		return PurgeReport{}, errors.New("message event retention cannot be negative")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PurgeReport{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `drop table if exists `+purgeMessageKeysTable); err != nil {
		return PurgeReport{}, fmt.Errorf("reset purge selection: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
create temporary table slacrawl_purge_message_keys (
  workspace_id text not null,
  channel_id text not null,
  ts text not null,
  primary key (workspace_id, channel_id, ts)
)
`); err != nil {
		return PurgeReport{}, fmt.Errorf("create purge selection: %w", err)
	}

	before := opts.Before.UTC()
	args := []any{purgeCutoffMicroseconds(before), purgeCutoffMicroseconds(before)}
	workspaceClause := ""
	if workspaceID := strings.TrimSpace(opts.WorkspaceID); workspaceID != "" {
		workspaceClause = " and workspace_id = ?"
		args = append(args, workspaceID)
	}
	if _, err := tx.ExecContext(ctx, `
insert into `+purgeMessageKeysTable+` (workspace_id, channel_id, ts)
select workspace_id, channel_id, ts
from messages
where (
  (
    ts like 'draft:%'
    and `+timestampedDraftSQL+`
    and cast(round(cast(substr(ts, 7, instr(substr(ts, 7), ':') - 1) as real) * 1000000.0) as integer) < ?
  )
  or (
    ts not like 'draft:%'
    and (
      case
        when trim(coalesce(thread_ts, '')) <> '' then cast(round(cast(thread_ts as real) * 1000000.0) as integer)
        else cast(round(cast(ts as real) * 1000000.0) as integer)
      end
    ) < ?
  )
)`+workspaceClause, args...); err != nil {
		return PurgeReport{}, fmt.Errorf("select purge messages: %w", err)
	}
	if err := selectUntimestampedPurgeDrafts(ctx, tx, before, opts.WorkspaceID); err != nil {
		return PurgeReport{}, err
	}
	if err := selectMessageEventsForCompaction(ctx, tx, opts.WorkspaceID, opts.KeepMessageEvents); err != nil {
		return PurgeReport{}, err
	}

	report, err := readPurgeReport(ctx, tx, opts.KeepMessageEvents > 0)
	if err != nil {
		return PurgeReport{}, err
	}
	if opts.Delete && opts.RequireNoMedia && len(report.Media) > 0 {
		return PurgeReport{}, errors.New("purge requires cached media cleanup")
	}
	if opts.Delete {
		if err := setPurgeScopeFloor(ctx, tx, before, opts.WorkspaceID); err != nil {
			return PurgeReport{}, err
		}
		if err := setPurgeChannelSeeds(ctx, tx, opts.WorkspaceID); err != nil {
			return PurgeReport{}, err
		}
		if err := setPurgeRetentionFloors(ctx, tx, before, opts.WorkspaceID); err != nil {
			return PurgeReport{}, err
		}
		if err := deletePurgeSelection(ctx, tx); err != nil {
			return PurgeReport{}, err
		}
		if err := deleteMessageEventCompactionSelection(ctx, tx, opts.KeepMessageEvents > 0); err != nil {
			return PurgeReport{}, err
		}
	}
	if opts.KeepMessageEvents > 0 {
		if _, err := tx.ExecContext(ctx, `drop table `+purgeMessageEventIDsTable); err != nil {
			return PurgeReport{}, fmt.Errorf("drop message event compaction selection: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `drop table `+purgeMessageKeysTable); err != nil {
		return PurgeReport{}, fmt.Errorf("drop purge selection: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return PurgeReport{}, err
	}
	return report, nil
}

func setPurgeScopeFloor(ctx context.Context, tx *sql.Tx, before time.Time, workspaceID string) error {
	entityID := strings.TrimSpace(workspaceID)
	if entityID == "" {
		entityID = "*"
	}
	_, err := tx.ExecContext(ctx, `
insert into sync_state (source_name, entity_type, entity_id, value, updated_at)
values (?, ?, ?, ?, ?)
on conflict(source_name, entity_type, entity_id) do update set
  value = case
    when cast(excluded.value as real) > cast(sync_state.value as real) then excluded.value
    else sync_state.value
  end,
  updated_at = excluded.updated_at
`, retentionFloorSource, retentionScopeEntityType, entityID, formatRetentionFloor(before), formatDBTime(time.Now().UTC()))
	if err != nil {
		return fmt.Errorf("set purge scope floor: %w", err)
	}
	return nil
}

func setPurgeChannelSeeds(ctx context.Context, tx *sql.Tx, workspaceID string) error {
	workspaceID = strings.TrimSpace(workspaceID)
	_, err := tx.ExecContext(ctx, `
insert into sync_state (source_name, entity_type, entity_id, value, updated_at)
select ?, ?, m.workspace_id || '|' || m.channel_id, '1', ?
from messages m
where (? = '' or m.workspace_id = ?)
  and m.ts not like 'draft:%'
group by m.workspace_id, m.channel_id
on conflict(source_name, entity_type, entity_id) do update set
  value = excluded.value,
  updated_at = excluded.updated_at
`, retentionFloorSource, retentionSeedEntityType, formatDBTime(time.Now().UTC()), workspaceID, workspaceID)
	if err != nil {
		return fmt.Errorf("set purge channel seeds: %w", err)
	}
	return nil
}

func setPurgeRetentionFloors(ctx context.Context, tx *sql.Tx, before time.Time, workspaceID string) error {
	workspaceID = strings.TrimSpace(workspaceID)
	floor := formatRetentionFloor(before)
	_, err := tx.ExecContext(ctx, `
insert into sync_state (source_name, entity_type, entity_id, value, updated_at)
select ?, ?, scoped.workspace_id || '|' || scoped.channel_id, ?, ?
from (
  select c.workspace_id, c.id as channel_id
  from channels c
  where (? = '' or c.workspace_id = ?)
  union
  select m.workspace_id, m.channel_id
  from messages m
  where (? = '' or m.workspace_id = ?)
) scoped
where true
on conflict(source_name, entity_type, entity_id) do update set
  value = case
    when cast(excluded.value as real) > cast(sync_state.value as real) then excluded.value
    else sync_state.value
  end,
  updated_at = excluded.updated_at
`,
		retentionFloorSource,
		retentionFloorEntityType,
		floor,
		formatDBTime(time.Now().UTC()),
		workspaceID,
		workspaceID,
		workspaceID,
		workspaceID,
	)
	if err != nil {
		return fmt.Errorf("set purge retention floors: %w", err)
	}
	return nil
}

func formatRetentionFloor(before time.Time) string {
	before = before.UTC()
	seconds := before.Unix()
	microseconds := (before.Nanosecond() + int(time.Microsecond) - 1) / int(time.Microsecond)
	if microseconds == int(time.Second/time.Microsecond) {
		seconds++
		microseconds = 0
	}
	return fmt.Sprintf("%d.%06d", seconds, microseconds)
}

func purgeCutoffMicroseconds(before time.Time) int64 {
	before = before.UTC()
	microseconds := int64((before.Nanosecond() + int(time.Microsecond) - 1) / int(time.Microsecond))
	return before.Unix()*int64(time.Second/time.Microsecond) + microseconds
}

func selectUntimestampedPurgeDrafts(ctx context.Context, tx *sql.Tx, before time.Time, workspaceID string) error {
	args := []any{}
	workspaceClause := ""
	if workspaceID = strings.TrimSpace(workspaceID); workspaceID != "" {
		workspaceClause = " and workspace_id = ?"
		args = append(args, workspaceID)
	}
	rows, err := tx.QueryContext(ctx, `
select workspace_id, channel_id, ts, updated_at, `+ObservationTimeSQL("messages")+`
from messages
where ts like 'draft:%'
  and not (`+timestampedDraftSQL+`)
`+workspaceClause, args...)
	if err != nil {
		return fmt.Errorf("select untimestamped purge drafts: %w", err)
	}
	type draftKey struct {
		workspaceID string
		channelID   string
		ts          string
	}
	var selected []draftKey
	for rows.Next() {
		var workspaceID, channelID, ts, updatedAtValue, replay string
		if err := rows.Scan(&workspaceID, &channelID, &ts, &updatedAtValue, &replay); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read untimestamped purge draft: %w", err)
		}
		updatedAtValue = LatestDBTime(updatedAtValue, replay)
		updatedAt, err := time.Parse(time.RFC3339Nano, updatedAtValue)
		if err != nil {
			_ = rows.Close()
			return fmt.Errorf("parse draft %s/%s updated_at %q: %w", channelID, ts, updatedAtValue, err)
		}
		draftCutoff := before
		if updatedAt.Nanosecond() == 0 {
			draftCutoff = before.Truncate(time.Second)
		}
		if updatedAt.Before(draftCutoff) {
			selected = append(selected, draftKey{workspaceID: workspaceID, channelID: channelID, ts: ts})
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read untimestamped purge drafts: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close untimestamped purge drafts: %w", err)
	}
	for _, key := range selected {
		if _, err := tx.ExecContext(ctx, `
insert or ignore into `+purgeMessageKeysTable+` (workspace_id, channel_id, ts)
values (?, ?, ?)
`, key.workspaceID, key.channelID, key.ts); err != nil {
			return fmt.Errorf("select untimestamped purge draft %s/%s: %w", key.channelID, key.ts, err)
		}
	}
	return nil
}

func selectMessageEventsForCompaction(ctx context.Context, tx *sql.Tx, workspaceID string, keep int) error {
	if keep == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `drop table if exists `+purgeMessageEventIDsTable); err != nil {
		return fmt.Errorf("reset message event compaction selection: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
create temporary table slacrawl_purge_message_event_ids (
  id integer primary key
)
`); err != nil {
		return fmt.Errorf("create message event compaction selection: %w", err)
	}
	workspaceID = strings.TrimSpace(workspaceID)
	if _, err := tx.ExecContext(ctx, `
insert into `+purgeMessageEventIDsTable+` (id)
select id
from (
  select
    e.id,
    row_number() over (
      partition by e.channel_id, e.ts, e.event_type, e.source_name
      order by e.id desc
    ) as retention_rank
  from message_events e
  join messages m on m.channel_id = e.channel_id and m.ts = e.ts
  where (? = '' or m.workspace_id = ?)
    and not exists (
      select 1
      from `+purgeMessageKeysTable+` p
      where p.workspace_id = m.workspace_id and p.channel_id = e.channel_id and p.ts = e.ts
    )
)
where retention_rank > ?
`, workspaceID, workspaceID, keep); err != nil {
		return fmt.Errorf("select message events for compaction: %w", err)
	}
	return nil
}

func readPurgeReport(ctx context.Context, tx *sql.Tx, compactMessageEvents bool) (PurgeReport, error) {
	report := PurgeReport{}
	counts := []struct {
		label string
		query string
		dest  *int64
	}{
		{"messages", `select count(*) from ` + purgeMessageKeysTable, &report.Messages},
		{"message events", `
select count(*)
from message_events e
join ` + purgeMessageKeysTable + ` p on p.channel_id = e.channel_id and p.ts = e.ts
join messages m on m.workspace_id = p.workspace_id and m.channel_id = e.channel_id and m.ts = e.ts
`, &report.MessageEvents},
		{"message files", `
select count(*)
from message_files f
join ` + purgeMessageKeysTable + ` p on p.workspace_id = f.workspace_id and p.channel_id = f.channel_id and p.ts = f.ts
`, &report.MessageFiles},
		{"mentions", `
select count(*)
from message_mentions m
join ` + purgeMessageKeysTable + ` p on p.channel_id = m.channel_id and p.ts = m.ts
join messages msg on msg.workspace_id = p.workspace_id and msg.channel_id = m.channel_id and msg.ts = m.ts
`, &report.Mentions},
		{"embedding jobs", `
select count(*)
from embedding_jobs e
join ` + purgeMessageKeysTable + ` p on p.channel_id = e.channel_id and p.ts = e.ts
join messages m on m.workspace_id = p.workspace_id and m.channel_id = e.channel_id and m.ts = e.ts
`, &report.EmbeddingJobs},
		{"FTS entries", `
select count(*)
from message_fts f
join messages m on m.rowid = f.rowid
join ` + purgeMessageKeysTable + ` p
  on p.workspace_id = m.workspace_id and p.channel_id = m.channel_id and p.ts = m.ts
`, &report.FTSEntries},
	}
	for _, count := range counts {
		if err := tx.QueryRowContext(ctx, count.query).Scan(count.dest); err != nil {
			return PurgeReport{}, fmt.Errorf("count purge %s: %w", count.label, err)
		}
	}
	if compactMessageEvents {
		if err := tx.QueryRowContext(ctx, `select count(*) from `+purgeMessageEventIDsTable).Scan(&report.CompactedMessageEvents); err != nil {
			return PurgeReport{}, fmt.Errorf("count compacted message events: %w", err)
		}
	}

	rows, err := tx.QueryContext(ctx, `
select f.media_path, max(f.content_size)
from message_files f
join `+purgeMessageKeysTable+` p on p.workspace_id = f.workspace_id and p.channel_id = f.channel_id and p.ts = f.ts
where trim(coalesce(f.media_path, '')) <> ''
  and not exists (
    select 1
    from message_files other
    where other.media_path = f.media_path
      and not exists (
        select 1
        from `+purgeMessageKeysTable+` selected
        where selected.workspace_id = other.workspace_id and selected.channel_id = other.channel_id and selected.ts = other.ts
      )
  )
group by f.media_path
order by f.media_path
`)
	if err != nil {
		return PurgeReport{}, fmt.Errorf("list purge media: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var item PurgeMedia
		if err := rows.Scan(&item.Path, &item.Size); err != nil {
			return PurgeReport{}, err
		}
		report.Media = append(report.Media, item)
	}
	if err := rows.Err(); err != nil {
		return PurgeReport{}, err
	}
	return report, nil
}

func deletePurgeSelection(ctx context.Context, tx *sql.Tx) error {
	deletes := []struct {
		label string
		query string
	}{
		{"pending threads", `
delete from sync_state
where source_name in ('api-user', 'mcp') and entity_type = 'thread_pending_v1'
  and exists (
    select 1 from ` + purgeMessageKeysTable + ` p
    where p.workspace_id = json_extract(sync_state.entity_id, '$[0]')
      and p.channel_id = json_extract(sync_state.entity_id, '$[1]')
      and p.ts = json_extract(sync_state.entity_id, '$[2]')
  )`},
		{"API thread skips", `
delete from sync_state
where source_name = 'api-user' and entity_type = 'thread_skip'
  and exists (
    select 1 from ` + purgeMessageKeysTable + ` p
    where sync_state.entity_id = p.workspace_id || '|' || p.channel_id || '|' || p.ts
  )`},
		{"message events", `
delete from message_events
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  join messages m on m.workspace_id = p.workspace_id and m.channel_id = message_events.channel_id and m.ts = message_events.ts
  where p.channel_id = message_events.channel_id and p.ts = message_events.ts
)`},
		{"message event heads", `
delete from message_event_heads
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  join messages m on m.workspace_id = p.workspace_id and m.channel_id = message_event_heads.channel_id and m.ts = message_event_heads.ts
  where p.channel_id = message_event_heads.channel_id and p.ts = message_event_heads.ts
)`},
		{"message files", `
delete from message_files
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  where p.workspace_id = message_files.workspace_id and p.channel_id = message_files.channel_id and p.ts = message_files.ts
)`},
		{"mentions", `
delete from message_mentions
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  join messages m on m.workspace_id = p.workspace_id and m.channel_id = message_mentions.channel_id and m.ts = message_mentions.ts
  where p.channel_id = message_mentions.channel_id and p.ts = message_mentions.ts
)`},
		{"embedding jobs", `
delete from embedding_jobs
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  join messages m on m.workspace_id = p.workspace_id and m.channel_id = embedding_jobs.channel_id and m.ts = embedding_jobs.ts
  where p.channel_id = embedding_jobs.channel_id and p.ts = embedding_jobs.ts
)`},
		{"FTS entries", `
delete from message_fts
where rowid in (
  select m.rowid
  from messages m
  join ` + purgeMessageKeysTable + ` p
    on p.workspace_id = m.workspace_id and p.channel_id = m.channel_id and p.ts = m.ts
)`},
		{"messages", `
delete from messages
where exists (
  select 1 from ` + purgeMessageKeysTable + ` p
  where p.workspace_id = messages.workspace_id and p.channel_id = messages.channel_id and p.ts = messages.ts
)`},
	}
	for _, deletion := range deletes {
		if _, err := tx.ExecContext(ctx, deletion.query); err != nil {
			return fmt.Errorf("delete purge %s: %w", deletion.label, err)
		}
	}
	return nil
}

func deleteMessageEventCompactionSelection(ctx context.Context, tx *sql.Tx, selected bool) error {
	if !selected {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
delete from message_events
where id in (select id from `+purgeMessageEventIDsTable+`)
`); err != nil {
		return fmt.Errorf("compact retained message events: %w", err)
	}
	return nil
}

func (s *Store) Vacuum(ctx context.Context) error {
	return s.vacuum(ctx, nil)
}

func (s *Store) vacuum(ctx context.Context, afterPrepare func()) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	var databaseSequence int
	var databaseName, databasePath string
	if err := conn.QueryRowContext(ctx, `pragma database_list`).Scan(&databaseSequence, &databaseName, &databasePath); err != nil {
		_ = conn.Close()
		return fmt.Errorf("inspect vacuum database: %w", err)
	}
	if databaseName != "main" || strings.TrimSpace(databasePath) == "" {
		_ = conn.Close()
		return errors.New("vacuum is not supported for in-memory databases")
	}
	poisonStore := false
	defer releaseExclusiveSQLiteConnection(conn)
	defer func() {
		if poisonStore {
			_ = s.db.Close()
			return
		}
		s.searchIndexUnavailable.Store(false)
	}()

	var lockingMode string
	if err := conn.QueryRowContext(ctx, `pragma locking_mode = exclusive`).Scan(&lockingMode); err != nil {
		return fmt.Errorf("enable exclusive vacuum locking: %w", err)
	}
	if !strings.EqualFold(lockingMode, "exclusive") {
		return fmt.Errorf("enable exclusive vacuum locking: sqlite returned %q", lockingMode)
	}
	s.searchIndexUnavailable.Store(true)
	if _, err := conn.ExecContext(ctx, `begin exclusive`); err != nil {
		return fmt.Errorf("lock database for vacuum: %w", err)
	}
	if err := markSearchIndexRebuildPending(ctx, conn); err != nil {
		return fmt.Errorf("mark search index for post-vacuum rebuild: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `delete from message_fts`); err != nil {
		return fmt.Errorf("clear search index before vacuum: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `commit`); err != nil {
		recoveryErr := recoverSearchIndexOnExclusiveConnection(conn)
		if recoveryErr != nil {
			poisonStore = true
		}
		return errors.Join(
			fmt.Errorf("prepare search index for vacuum: %w", err),
			wrapSearchIndexRecoveryError(recoveryErr),
		)
	}
	if afterPrepare != nil {
		afterPrepare()
	}

	_, vacuumErr := conn.ExecContext(ctx, "vacuum")
	if rebuildErr := rebuildSearchIndexesOnExclusiveConnection(ctx, conn); rebuildErr != nil {
		recoveryErr := recoverSearchIndexOnExclusiveConnection(conn)
		if recoveryErr != nil {
			poisonStore = true
		}
		return errors.Join(
			vacuumErr,
			fmt.Errorf("rebuild search index after vacuum: %w", rebuildErr),
			wrapSearchIndexRecoveryError(recoveryErr),
		)
	}
	return vacuumErr
}

func recoverSearchIndexOnExclusiveConnection(conn *sql.Conn) error {
	recoveryCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	_, _ = conn.ExecContext(recoveryCtx, `rollback`)
	return rebuildSearchIndexesOnExclusiveConnection(recoveryCtx, conn)
}

func wrapSearchIndexRecoveryError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("recover search index after vacuum failure: %w", err)
}

func rebuildSearchIndexesOnExclusiveConnection(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, `begin exclusive`); err != nil {
		return err
	}
	if err := rebuildSearchIndexesInTransaction(ctx, conn); err != nil {
		_, _ = conn.ExecContext(context.Background(), `rollback`)
		return err
	}
	if _, err := conn.ExecContext(ctx, `commit`); err != nil {
		_, _ = conn.ExecContext(context.Background(), `rollback`)
		return err
	}
	return nil
}

func releaseExclusiveSQLiteConnection(conn *sql.Conn) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = conn.ExecContext(cleanupCtx, `rollback`)
	var lockingMode string
	err := conn.QueryRowContext(cleanupCtx, `pragma locking_mode = normal`).Scan(&lockingMode)
	if err == nil && !strings.EqualFold(lockingMode, "normal") {
		err = fmt.Errorf("sqlite returned locking mode %q", lockingMode)
	}
	if err == nil {
		var schemaVersion int
		err = conn.QueryRowContext(cleanupCtx, `pragma user_version`).Scan(&schemaVersion)
	}
	if err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	_ = conn.Close()
}

func (s *Store) UnreferencedPurgeMediaAfter(ctx context.Context, items, removed []PurgeMedia) ([]PurgeMedia, int64, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = tx.Rollback() }()
	removedPaths := make(map[string]struct{}, len(removed))
	for _, item := range removed {
		removedPaths[item.Path] = struct{}{}
	}
	unreferenced, retained, err := filterUnreferencedPurgeMedia(ctx, tx, items, removedPaths)
	if err != nil {
		return nil, 0, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return unreferenced, retained, nil
}

func (s *Store) WithUnreferencedPurgeMedia(ctx context.Context, items []PurgeMedia, fn func([]PurgeMedia) error) (int64, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "begin immediate"); err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "rollback")
		}
	}()

	unreferenced, retained, err := filterUnreferencedPurgeMedia(ctx, conn, items, nil)
	if err != nil {
		return 0, err
	}
	if err := fn(unreferenced); err != nil {
		return retained, err
	}
	if _, err := conn.ExecContext(ctx, "commit"); err != nil {
		return retained, err
	}
	committed = true
	return retained, nil
}

func filterUnreferencedPurgeMedia(ctx context.Context, q storedb.DBTX, items []PurgeMedia, removedPaths map[string]struct{}) ([]PurgeMedia, int64, error) {
	rows, err := q.QueryContext(ctx, `
select distinct media_path
from message_files
where trim(coalesce(media_path, '')) <> ''
`)
	if err != nil {
		return nil, 0, err
	}
	referencedPaths := make(map[string]struct{})
	for rows.Next() {
		var mediaPath string
		if err := rows.Scan(&mediaPath); err != nil {
			_ = rows.Close()
			return nil, 0, err
		}
		if _, removed := removedPaths[mediaPath]; removed {
			continue
		}
		referencedPaths[strings.ToLower(mediaPath)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, 0, err
	}
	if err := rows.Close(); err != nil {
		return nil, 0, err
	}

	unreferenced := make([]PurgeMedia, 0, len(items))
	var retained int64
	for _, item := range items {
		_, referenced := referencedPaths[strings.ToLower(item.Path)]
		if referenced {
			retained++
			continue
		}
		unreferenced = append(unreferenced, item)
	}
	return unreferenced, retained, nil
}
