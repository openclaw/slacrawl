package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/openclaw/slacrawl/internal/store/storedb"
)

// Replays must still win over older share rows and delayed delete events.
// Keep one private clock per unchanged row, keyed by the native primary
// key (rowids can move during VACUUM). Any replacement retires the clock.
func installObservationClocks(tx *sql.Tx) error {
	if _, err := tx.Exec(localSyncSchema + `
create table if not exists row_observations (
 table_name text not null,
 row_key text not null,
 observed_at text not null,
 primary key(table_name,row_key)
) without rowid;`); err != nil {
		return err
	}
	for _, t := range nativeChangeTables {
		if t.name == "sync_state" {
			continue
		}
		for _, op := range []string{"insert", "update", "delete"} {
			ref := "old"
			if op == "insert" {
				ref = "new"
			}
			ddl := fmt.Sprintf(`create trigger if not exists clear_observation_%[1]s_%[2]s after %[2]s on %[1]s
begin delete from row_observations where table_name='%[1]s' and row_key=json_array(%[3]s); end`, t.name, op, ref+"."+strings.Join(t.keys, ","+ref+"."))
			if _, err := tx.Exec(ddl); err != nil {
				return err
			}
		}
	}
	return nil
}

func recordReplay(ctx context.Context, q storedb.DBTX, table, observed string, keys ...string) error {
	args := []any{table, observed}
	for _, key := range keys {
		args = append(args, key)
	}
	_, err := q.ExecContext(ctx, `insert into row_observations(table_name,observed_at,row_key)
 values(?,?,json_array(?`+strings.Repeat(",?", len(keys)-1)+`))
 on conflict(table_name,row_key) do update set observed_at=excluded.observed_at
 where rtrim(observed_at,'Z') < rtrim(excluded.observed_at,'Z')`, args...)
	return err
}

// ObservationTimeSQL selects a private UTC replay timestamp if present.
// The table and columns come exclusively from the native schema.
func ObservationTimeSQL(table string) string {
	for _, t := range nativeChangeTables {
		if t.name == table && table != "sync_state" {
			return fmt.Sprintf(`coalesce((select observed_at from row_observations where table_name='%s' and row_key=json_array(%s)),'')`, t.name, strings.Join(t.keys, ","))
		}
	}
	return ""
}

// Repeated absence is fresh evidence for share merge too. A nil file list
// carries no such evidence, unlike an explicitly empty list or a deletion.
func recordAbsentChildren(ctx context.Context, q storedb.DBTX, message Message, includeFiles bool) error {
	_, err := q.ExecContext(ctx, `insert into row_observations(table_name,row_key,observed_at)
select 'message_mentions', json_array(channel_id,ts,mention_type,target_id), ?3
from message_mentions
where channel_id=?1 and ts=?2 and deleted_at is not null and updated_at<>?3
union all
select 'message_files', json_array(channel_id,ts,file_id), ?3
from message_files
where ?4 and channel_id=?1 and ts=?2 and deleted_at is not null and updated_at<>?3
on conflict(table_name,row_key) do update set observed_at=excluded.observed_at
where rtrim(observed_at,'Z') < rtrim(excluded.observed_at,'Z')`, message.ChannelID, message.TS, formatDBTime(message.UpdatedAt), includeFiles)
	return err
}

// LatestDBTime preserves offsets and fractional seconds from imported
// versions. Only the local clock values are guaranteed to be UTC.
func LatestDBTime(version, replay string) string {
	if replay != "" && CompareDBTimes(replay, version) > 0 {
		return replay
	}
	return version
}

// ObserveDeletedParents runs after both merge and restore have loaded all
// children. A share may omit an existing child or contain a tombstone
// older than its parent's deletion. Keep the original reason in either case.
func ObserveDeletedParents(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `select channel_id,ts,updated_at,`+ObservationTimeSQL("messages")+`
 from messages where trim(coalesce(deleted_ts,''))<>''`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var msg Message
		var updated, replay string
		if err := rows.Scan(&msg.ChannelID, &msg.TS, &updated, &replay); err != nil {
			return err
		}
		msg.UpdatedAt = parseDBTime(LatestDBTime(updated, replay))
		if !msg.UpdatedAt.IsZero() {
			if err := recordAbsentChildren(ctx, tx, msg, true); err != nil {
				return err
			}
		}
	}
	return rows.Err()
}
