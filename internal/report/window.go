package report

import (
	"fmt"
	"time"
)

// Keep the full Slack timestamp: truncating seconds includes messages outside
// the advertised window when a boundary falls within a second.
const messageWindowSQL = `m.ts not like 'draft:%'
  and instr(m.ts, '.') > 0
  and m.ts >= ?
  and m.ts <= ?`

// Some sources omit thread_ts on roots with reply metadata. Count rows, since
// two channels may have roots with the same timestamp.
const threadCountSQL = `count(case when m.thread_ts = m.ts
  or (coalesce(m.thread_ts, '') = '' and m.reply_count > 0) then 1 end)`

func slackTSBoundary(t time.Time) string {
	t = t.UTC()
	return fmt.Sprintf("%d.%06d", t.Unix(), t.Nanosecond()/1000)
}

func slackTSLowerBound(t time.Time) string {
	// Slack timestamps have microsecond precision; round a lower bound up so
	// a message just before a nanosecond-resolution clock is not included.
	if remainder := time.Duration(t.Nanosecond()) % time.Microsecond; remainder != 0 {
		t = t.Add(time.Microsecond - remainder)
	}
	return slackTSBoundary(t)
}

func reportTime(now time.Time) time.Time {
	if now.IsZero() {
		now = time.Now()
	}
	return now.UTC()
}

func lookback(d, fallback time.Duration) time.Duration {
	if d == 0 {
		return fallback
	}
	if d < 0 {
		return -d
	}
	return d
}

// All message summaries accept a channel ID or its workspace-local name.
func messageWindow(since, until time.Time, workspaceID, channel string) (string, []any) {
	clause := `
from messages m
left join channels c on c.id = m.channel_id and c.workspace_id = m.workspace_id
where ` + messageWindowSQL
	args := []any{slackTSLowerBound(since), slackTSBoundary(until)}
	if workspaceID != "" {
		clause += " and m.workspace_id = ?"
		args = append(args, workspaceID)
	}
	if channel != "" {
		clause += " and (m.channel_id = ? or c.name = ?)"
		args = append(args, channel, channel)
	}
	return clause, args
}
