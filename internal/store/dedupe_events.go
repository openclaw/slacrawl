package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"

	crawlstore "github.com/openclaw/crawlkit/store"
)

// OpenEventMaintenance skips archive creation, migrations and write-time
// repairs. A preview never opens a writable connection.
func OpenEventMaintenance(ctx context.Context, path string, apply bool) (*Store, error) {
	reader, err := OpenReadOnly(path)
	if err != nil {
		return nil, err
	}
	version, err := readSchemaVersion(reader.db)
	if err != nil || version != schemaVersion {
		_ = reader.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("event cleanup needs archive schema %d, found %d; upgrade the archive first", schemaVersion, version)
	}
	if !apply {
		return reader, nil
	}
	if err := reader.Close(); err != nil {
		return nil, err
	}
	base, err := crawlstore.Open(ctx, crawlstore.Options{Path: path})
	if err != nil {
		return nil, err
	}
	return &Store{db: base.DB()}, nil
}

// DedupeMessageEvents only removes adjacent equivalent observations in
// each source's stream. A change of event type also breaks a run.
func (s *Store) DedupeMessageEvents(ctx context.Context, workspace string, apply bool) (int64, error) {
	tx, commit, rollback, err := s.beginMessageTransaction(ctx, apply)
	if err != nil {
		return 0, err
	}
	defer rollback()

	if apply {
		if _, err := tx.ExecContext(ctx, messageEventLookupSchema); err != nil {
			return 0, err
		}
	}
	rows, err := tx.QueryContext(ctx, `
select e.id, e.channel_id, e.ts, e.source_name, e.event_type, e.payload_json, e.created_at
from message_events e
where e.source_name in ('api-bot','api-user','desktop-indexeddb')
  and (? = '' or exists (
    select 1 from messages m where m.channel_id = e.channel_id and m.ts = e.ts and m.workspace_id = ?
  ))
order by e.channel_id, e.ts, e.id`, workspace, workspace)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	type stream struct{ channel, ts, source string }
	type observation struct {
		kind   string
		digest [sha256.Size]byte
	}
	type history struct {
		last      observation
		createdAt string
		count     int64
		ids       []int64
	}
	// The channel/ts index also orders equal keys by rowid. Keep at most
	// three source histories in memory, including for a read-only preview.
	histories := make(map[stream]*history)
	var ids []int64
	var count int64
	flush := func() error {
		for key, h := range histories {
			if h == nil || h.count == 0 {
				continue
			}
			count += h.count
			if apply {
				if err := saveEventObservation(ctx, tx, key.channel, key.ts, key.source, h.last.kind, h.createdAt, h.last.digest, false); err != nil {
					return err
				}
				ids = append(ids, h.ids...)
			}
		}
		clear(histories)
		return nil
	}
	var prior stream
	for rows.Next() {
		var id int64
		var key stream
		var value observation
		var payload, createdAt string
		if err := rows.Scan(&id, &key.channel, &key.ts, &key.source, &value.kind, &payload, &createdAt); err != nil {
			return 0, err
		}
		if key.channel != prior.channel || key.ts != prior.ts {
			if err := flush(); err != nil {
				return 0, err
			}
			prior = key
		}
		h, seen := histories[key]
		// An older snapshot can arrive later through a share. If observation
		// and insertion order disagree, retain this entire stream.
		if seen && (h == nil || CompareDBTimes(createdAt, h.createdAt) < 0) {
			histories[key] = nil
			continue
		}
		if !seen {
			h = &history{}
			histories[key] = h
		}
		value.digest = sha256.Sum256([]byte(eventContent(key.source, payload)))
		if seen && h.last == value {
			h.count++
			if apply {
				h.ids = append(h.ids, id)
			}
		}
		h.createdAt, h.last = createdAt, value
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := flush(); err != nil {
		return 0, err
	}
	slices.Sort(ids)
	for batch := range slices.Chunk(ids, 1000) {
		data, err := json.Marshal(batch)
		if err != nil {
			return 0, err
		}
		result, err := tx.ExecContext(ctx, `delete from message_events where id in (select value from json_each(?))`, string(data))
		if err != nil {
			return 0, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		if n != int64(len(batch)) {
			return 0, fmt.Errorf("removed %d of %d duplicate message events", n, len(batch))
		}
	}
	if err := commit(); err != nil {
		return 0, err
	}
	return count, nil
}

// SeedMessageObservations reconciles imported events with local observations.
// The selected live message is authoritative for its source even after clock
// corrections. A deleted row can retain an older body from a different source.
// If insertion order disagrees with time for a noncanonical stream, an
// empty comparison type forces a fresh observation on the next sync.
func SeedMessageObservations(ctx context.Context, tx *sql.Tx, priorID int64) error {
	rows, err := tx.QueryContext(ctx, `
select e.channel_id,e.ts,e.source_name,
       case when e.id = (select max(i.id) from message_events i
                        where i.channel_id=e.channel_id and i.ts=e.ts and i.source_name=e.source_name)
            then e.event_type else '' end,
       e.created_at,'',e.payload_json,0
from message_events e
where e.id > ? and e.source_name in ('api-bot','api-user','desktop-indexeddb')
  and not exists (select 1 from messages m
    where m.channel_id=e.channel_id and m.ts=e.ts and m.source_name=e.source_name and coalesce(m.deleted_ts,'')='')
  and e.id = (select newest.id from message_events newest
      where newest.channel_id=e.channel_id and newest.ts=e.ts and newest.source_name=e.source_name
      order by rtrim(newest.created_at,'Z') desc, newest.id desc limit 1)
union all
select m.channel_id,m.ts,m.source_name,
       case when coalesce(m.edited_ts,'')='' then 'message' else 'message_changed' end,
       m.updated_at,`+ObservationTimeSQL("messages")+`,m.raw_json,1
from messages m
where m.source_name in ('api-bot','api-user','desktop-indexeddb')
  and coalesce(m.deleted_ts,'')=''`, priorID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var msg Message
		var observed, replay, kind string
		var canonical bool
		if err := rows.Scan(&msg.ChannelID, &msg.TS, &msg.SourceName, &kind, &observed, &replay, &msg.RawJSON, &canonical); err != nil {
			return err
		}
		digest := sha256.Sum256([]byte(eventContent(msg.SourceName, msg.RawJSON)))
		if canonical {
			err = seedCanonicalObservation(ctx, tx, msg, kind, LatestDBTime(observed, replay), digest, true)
		} else {
			// An imported change can fall between two observations that
			// looked identical locally. Preserve the later observation time
			// but require a new event before suppressing another repeat.
			if _, err := tx.ExecContext(ctx, `
update message_event_observations set event_type=''
where channel_id=? and ts=? and source_name=?
  and rtrim(observed_at,'Z') > rtrim(?,'Z')
  and (event_type<>? or content_hash<>?)`, msg.ChannelID, msg.TS, msg.SourceName, observed, kind, digest[:]); err != nil {
				return err
			}
			err = saveEventObservation(ctx, tx, msg.ChannelID, msg.TS, msg.SourceName, kind, observed, digest, false)
		}
		if err != nil {
			return err
		}
	}
	return rows.Err()
}
