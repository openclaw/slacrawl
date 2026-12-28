package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/openclaw/slacrawl/internal/store/storedb"
)

const APIHistoryEntityType = "history_coverage_v1"

var ErrInvalidAPIHistory = errors.New("invalid API history checkpoint")

var ErrAPIHistorySuperseded = errors.New("API history attempt was superseded; retry the selected scope")

var ErrAPIHistoryUnqualified = errors.New("incremental sync requires local completed history; qualify the selected source and channel before scheduling")

// Since is the exact normalized invocation bound, separate from ordinary/Full.
type APIHistoryScope struct {
	SourceName  string
	WorkspaceID string
	ChannelID   string
	Since       string
}

// Latest is the completed requested horizon, including empty history.
// Unlike MCP history, it is not a returned-message watermark.
type APIHistoryState struct {
	Complete      bool    `json:"complete"`
	Latest        string  `json:"latest"`
	Pending       *string `json:"pending,omitempty"`
	Generation    string  `json:"generation,omitempty"`
	PendingLatest string  `json:"pending_latest,omitempty"`
}

type APIHistoryOptions struct {
	Full             bool
	RestoreRequested bool
	RequireComplete  bool
}

type APIHistoryAttempt struct {
	APIHistoryScope
	Generation       string
	Resuming         bool
	Oldest           string
	Latest           string
	EnforceRetention bool
	Inclusive        bool
}

func (scope APIHistoryScope) key() (string, error) {
	if (scope.SourceName != "api-bot" && scope.SourceName != "api-user") ||
		strings.TrimSpace(scope.WorkspaceID) == "" || strings.TrimSpace(scope.ChannelID) == "" {
		return "", errors.New("API history requires a source, workspace and channel")
	}
	if scope.Since != "" {
		if _, err := apiHistoryTimestamp(scope.Since); err != nil {
			return "", err
		}
	}
	key, err := json.Marshal([3]string{scope.WorkspaceID, scope.ChannelID, scope.Since})
	return string(key), err
}

// APIHistory reads only the selected canonical key; it does not audit aliases
// or establish archive-wide coverage.
func (s *Store) APIHistory(ctx context.Context, scope APIHistoryScope) (APIHistoryState, error) {
	key, err := scope.key()
	if err != nil {
		return APIHistoryState{}, err
	}
	return loadAPIHistory(ctx, s.q, scope.SourceName, key)
}

type APIHistoryHint struct {
	Name       string
	DM         bool
	Horizon    float64
	Pending    bool
	Generation string
}

// APIHistoryHints is a scheduling snapshot only. Unusable hints cannot certify
// coverage or bypass validation when BeginAPIHistory acquires a selected key.
func (s *Store) APIHistoryHints(ctx context.Context, source, workspaceID, since string) (map[string]APIHistoryHint, error) {
	rows, err := s.db.QueryContext(ctx, `select c.id, c.kind, c.name, h.value
from channels c join sync_state h on h.entity_id = json_array(c.workspace_id, c.id, ?)
where c.workspace_id = ? and h.source_name = ? and h.entity_type = ?`, since, workspaceID, source, APIHistoryEntityType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hints := make(map[string]APIHistoryHint)
	for rows.Next() {
		var id, kind, name, raw string
		if err := rows.Scan(&id, &kind, &name, &raw); err != nil {
			return nil, err
		}
		state, err := decodeAPIHistory(raw)
		if err != nil {
			continue
		}
		hint := APIHistoryHint{Name: name, DM: kind == "im" || kind == "mpim"}
		if state.Pending != nil {
			hint.Pending = true
			hint.Generation = state.Generation
			if state.PendingLatest != "" {
				hint.Horizon, _ = apiHistoryTimestamp(state.PendingLatest)
			}
		} else if state.Complete {
			hint.Horizon, _ = apiHistoryTimestamp(state.Latest)
		}
		hints[id] = hint
	}
	return hints, rows.Err()
}

// BeginAPIHistory owns bound selection and acquisition in one writer snapshot.
// An ordinary retry never inherits a previous Full attempt's restore permission.
func (s *Store) BeginAPIHistory(ctx context.Context, scope APIHistoryScope, opts APIHistoryOptions, horizon string) (APIHistoryAttempt, error) {
	if err := ctx.Err(); err != nil {
		return APIHistoryAttempt{}, err
	}
	key, err := scope.key()
	if err != nil {
		return APIHistoryAttempt{}, err
	}
	if opts.RequireComplete && (opts.Full || opts.RestoreRequested || scope.Since != "") {
		return APIHistoryAttempt{}, errors.New("incremental history cannot use Full, Since or restore permission")
	}
	if _, err := apiHistoryTimestamp(horizon); err != nil {
		return APIHistoryAttempt{}, err
	}
	q, commit, rollback, err := s.beginMessageTransaction(ctx, true)
	if err != nil {
		return APIHistoryAttempt{}, err
	}
	defer rollback()
	if err := apiHistoryOwner(ctx, q, scope); err != nil {
		return APIHistoryAttempt{}, err
	}
	queries := storedb.New(q)
	state, err := loadAPIHistory(ctx, queries, scope.SourceName, key)
	if err != nil {
		return APIHistoryAttempt{}, err
	}
	// Keep admission with bound selection so a missing checkpoint cannot turn
	// a scheduled incremental run into a first-time or pending full crawl.
	if opts.RequireComplete && (!state.Complete || (state.Pending != nil && *state.Pending == "")) {
		return APIHistoryAttempt{}, ErrAPIHistoryUnqualified
	}
	oldest := ""
	switch {
	case scope.Since != "":
		oldest = scope.Since
	case opts.Full:
	case state.Pending != nil:
		oldest = *state.Pending
	case state.Complete:
		latest, _ := apiHistoryTimestamp(state.Latest)
		oldest = strconv.FormatFloat(math.Max(latest-time.Hour.Seconds(), 0), 'f', 6, 64)
	}
	floor, err := retentionFloor(ctx, q, scope.WorkspaceID, scope.ChannelID)
	if err != nil {
		return APIHistoryAttempt{}, err
	}
	if floor != "" {
		if _, err := apiHistoryTimestamp(floor); err != nil {
			return APIHistoryAttempt{}, err
		}
	}
	restore := opts.RestoreRequested && (opts.Full || scope.Since != "")
	if scope.Since == "" && !opts.Full {
		oldest = (ChannelSyncCursor{RetentionFloor: floor}).ApplyRetentionFloor(oldest)
	}
	enforce := ShouldEnforceRetention(oldest, floor, restore)
	// A delayed caller clock must still request the whole inherited upper bound.
	// Completion will consume this recorded bound, never its caller's clock.
	for _, prior := range []string{state.Latest, state.PendingLatest} {
		if prior != "" {
			value, _ := apiHistoryTimestamp(prior)
			current, _ := apiHistoryTimestamp(horizon)
			if value > current {
				horizon = prior
			}
		}
	}
	resuming := state.Pending != nil
	state.Pending = new(oldest)
	state.Generation = rand.Text()
	state.PendingLatest = horizon
	if err := saveAPIHistory(ctx, queries, scope.SourceName, key, state); err != nil {
		return APIHistoryAttempt{}, err
	}
	if err := ctx.Err(); err != nil {
		return APIHistoryAttempt{}, err
	}
	if err := commit(); err != nil {
		return APIHistoryAttempt{}, err
	}
	return APIHistoryAttempt{APIHistoryScope: scope, Generation: state.Generation, Resuming: resuming, Oldest: oldest, Latest: horizon,
		EnforceRetention: enforce, Inclusive: enforce && floor != "" && oldest == floor}, nil
}

func (s *Store) CheckAPIHistory(ctx context.Context, attempt APIHistoryAttempt) error {
	_, err := checkAPIHistory(ctx, s.db, &attempt)
	return err
}

// CompleteAPIHistory cannot replace a newer Pending or complete a revoked scan.
func (s *Store) CompleteAPIHistory(ctx context.Context, attempt APIHistoryAttempt) error {
	q, commit, rollback, err := s.beginMessageTransaction(ctx, true)
	if err != nil {
		return err
	}
	defer rollback()
	state, err := checkAPIHistory(ctx, q, &attempt)
	if err != nil {
		return err
	}
	state.Latest = state.PendingLatest
	state.Complete = true
	state.Pending, state.Generation, state.PendingLatest = nil, "", ""
	key, _ := attempt.APIHistoryScope.key()
	if err := saveAPIHistory(ctx, storedb.New(q), attempt.SourceName, key, state); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return commit()
}

func checkAPIHistory(ctx context.Context, q storedb.DBTX, attempt *APIHistoryAttempt) (APIHistoryState, error) {
	if err := ctx.Err(); err != nil {
		return APIHistoryState{}, err
	}
	if attempt == nil {
		return APIHistoryState{}, nil
	}
	key, err := attempt.APIHistoryScope.key()
	if err != nil {
		return APIHistoryState{}, err
	}
	if attempt.Generation == "" {
		return APIHistoryState{}, ErrAPIHistorySuperseded
	}
	if err := apiHistoryOwner(ctx, q, attempt.APIHistoryScope); err != nil {
		return APIHistoryState{}, err
	}
	state, err := loadAPIHistory(ctx, storedb.New(q), attempt.SourceName, key)
	if err != nil {
		return APIHistoryState{}, err
	}
	if state.Pending == nil || state.Generation != attempt.Generation {
		return APIHistoryState{}, ErrAPIHistorySuperseded
	}
	return state, nil
}

func apiHistoryOwner(ctx context.Context, q storedb.DBTX, scope APIHistoryScope) error {
	owner, err := storedb.New(q).GetChannelWorkspace(ctx, scope.ChannelID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && owner != scope.WorkspaceID) {
		return errors.New("API history requires an existing channel owned by the selected workspace")
	}
	return err
}

func loadAPIHistory(ctx context.Context, q *storedb.Queries, source, key string) (APIHistoryState, error) {
	raw, err := q.GetSyncState(ctx, storedb.GetSyncStateParams{SourceName: source, EntityType: APIHistoryEntityType, EntityID: key})
	if errors.Is(err, sql.ErrNoRows) {
		return APIHistoryState{}, nil
	}
	if err != nil {
		return APIHistoryState{}, err
	}
	return decodeAPIHistory(raw)
}

func decodeAPIHistory(raw string) (APIHistoryState, error) {
	var state APIHistoryState
	if json.Unmarshal([]byte(raw), &state) != nil {
		return APIHistoryState{}, ErrInvalidAPIHistory
	}
	canonical, err := json.Marshal(state)
	if err != nil || !bytes.Equal(canonical, []byte(raw)) || state.Complete != (state.Latest != "") ||
		(state.Generation == "") != (state.PendingLatest == "") || (state.Generation != "" && state.Pending == nil) {
		return APIHistoryState{}, ErrInvalidAPIHistory
	}
	values := []string{state.Latest, state.PendingLatest}
	if state.Pending != nil {
		values = append(values, *state.Pending)
	}
	for _, value := range values {
		if value != "" {
			if _, err := apiHistoryTimestamp(value); err != nil {
				return APIHistoryState{}, ErrInvalidAPIHistory
			}
		}
	}
	if state.PendingLatest != "" && state.Latest != "" {
		pending, _ := apiHistoryTimestamp(state.PendingLatest)
		latest, _ := apiHistoryTimestamp(state.Latest)
		if pending < latest {
			return APIHistoryState{}, ErrInvalidAPIHistory
		}
	}
	return state, nil
}

func saveAPIHistory(ctx context.Context, q *storedb.Queries, source, key string, state APIHistoryState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return q.SetSyncState(ctx, storedb.SetSyncStateParams{SourceName: source, EntityType: APIHistoryEntityType,
		EntityID: key, Value: string(raw), UpdatedAt: formatDBTime(time.Now().UTC())})
}

func apiHistoryTimestamp(value string) (float64, error) {
	parsed, err := strconv.ParseFloat(value, 64)
	if value == "" || strings.TrimSpace(value) != value || err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, errors.New("API history requires a finite timestamp")
	}
	return parsed, nil
}

// HasIncompleteAPIHistory evaluates retained API records in one read snapshot.
// Empty workspaceID selects the archive. Missing records do not prove completion.
func (s *Store) HasIncompleteAPIHistory(ctx context.Context, workspaceID string) (bool, error) {
	return hasIncompleteAPIHistory(ctx, s.db, workspaceID)
}

func hasIncompleteAPIHistory(ctx context.Context, q storedb.DBTX, workspaceID string) (bool, error) {
	rows, err := q.QueryContext(ctx, `select source_name, entity_id, value from sync_state
where source_name in ('api-bot', 'api-user') and entity_type = ?
order by source_name, entity_id`, APIHistoryEntityType)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	incomplete := false
	for rows.Next() {
		var source, key, raw string
		if err := rows.Scan(&source, &key, &raw); err != nil {
			return false, err
		}
		scope, err := decodeAPIHistoryKey(source, key)
		if err != nil {
			return false, err
		}
		// An untrusted key cannot establish workspace ownership. Once canonical,
		// a foreign value cannot veto this workspace's cleanup or repair.
		if workspaceID != "" && scope.WorkspaceID != workspaceID {
			continue
		}
		state, err := decodeAPIHistory(raw)
		if err != nil {
			return false, err
		}
		incomplete = incomplete || !state.Complete || state.Pending != nil
	}
	// Do not return early on pending work: later malformed records still veto
	// the decision, and must never be hidden by SQL JSON filters or joins.
	if err := rows.Err(); err != nil {
		return false, err
	}
	return incomplete, nil
}

func decodeAPIHistoryKey(source, key string) (APIHistoryScope, error) {
	var parts [3]string
	if json.Unmarshal([]byte(key), &parts) == nil {
		scope := APIHistoryScope{SourceName: source, WorkspaceID: parts[0], ChannelID: parts[1], Since: parts[2]}
		if canonical, err := scope.key(); err == nil && canonical == key {
			return scope, nil
		}
	}
	return APIHistoryScope{}, errors.New("invalid API history checkpoint key")
}
