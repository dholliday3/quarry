package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// SyncRun is one finished sync of a source.
type SyncRun struct {
	SourceID  string    `json:"source_id"`
	Started   time.Time `json:"started_at"`
	Finished  time.Time `json:"finished_at"`
	Error     string    `json:"error,omitempty"`
	Batches   int       `json:"batches"`
	Upserted  int       `json:"upserted"`
	Unchanged int       `json:"unchanged"`
	Deleted   int       `json:"deleted"`
	Failed    int       `json:"failed"`
}

// SearchEntry is one search, as the search log keeps it.
type SearchEntry struct {
	At time.Time `json:"at"`
	// TokenID is the token that searched; Principal the person it searched
	// as, empty for nobody.
	TokenID   string `json:"token_id"`
	Principal string `json:"principal,omitempty"`
	Via       string `json:"via"` // api, mcp or memory
	Query     string `json:"query"`
	Mode      string `json:"mode"`
	// Filters holds the sources, dates and authors asked for, as JSON.
	Filters string `json:"filters,omitempty"`
	Results int    `json:"results"`
	TookMS  int64  `json:"took_ms"`
}

// KeepSyncRuns is how many runs per source the history keeps.
const KeepSyncRuns = 50

// Activity is the sync history and search log.
type Activity interface {
	RecordSyncRun(ctx context.Context, tenantID string, r SyncRun) error
	SyncRuns(ctx context.Context, tenantID, sourceID string, limit int) ([]SyncRun, error)
	LogSearches(ctx context.Context, tenantID string, entries []SearchEntry) error
	SearchLog(ctx context.Context, tenantID string, since time.Time, limit int) ([]SearchEntry, error)
	PruneSearchLog(ctx context.Context, before time.Time) (int64, error)
	// SearchStats counts searches since a time: all, those that found
	// nothing, and those that took over slowMS.
	SearchStats(ctx context.Context, tenantID string, since time.Time, slowMS int64) (total, empty, slow int64, err error)
}

var _ Activity = (*Store)(nil)

func (s *Store) RecordSyncRun(ctx context.Context, tenantID string, r SyncRun) error {
	_, err := s.Pool.Exec(ctx, `
		WITH ins AS (
			INSERT INTO sync_runs (tenant_id, source_id, started_at, finished_at, error, batches, upserted, unchanged, deleted, failed)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		)
		DELETE FROM sync_runs WHERE source_id = $2 AND id NOT IN (
			SELECT id FROM sync_runs WHERE source_id = $2 ORDER BY finished_at DESC, id DESC LIMIT $11)`,
		tenantID, r.SourceID, r.Started, r.Finished, r.Error, r.Batches, r.Upserted, r.Unchanged, r.Deleted, r.Failed, KeepSyncRuns-1)
	return err
}

func (s *Store) SyncRuns(ctx context.Context, tenantID, sourceID string, limit int) ([]SyncRun, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT source_id, started_at, finished_at, error, batches, upserted, unchanged, deleted, failed
		FROM sync_runs WHERE tenant_id = $1 AND ($2 = '' OR source_id = $2)
		ORDER BY finished_at DESC, id DESC LIMIT $3`, tenantID, sourceID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SyncRun{}
	for rows.Next() {
		var r SyncRun
		if err := rows.Scan(&r.SourceID, &r.Started, &r.Finished, &r.Error, &r.Batches, &r.Upserted, &r.Unchanged, &r.Deleted, &r.Failed); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) LogSearches(ctx context.Context, tenantID string, entries []SearchEntry) error {
	if len(entries) == 0 {
		return nil
	}
	rows := make([][]any, len(entries))
	for i, e := range entries {
		rows[i] = []any{tenantID, e.At, e.TokenID, e.Principal, e.Via, e.Query, e.Mode, e.Filters, e.Results, e.TookMS}
	}
	_, err := s.Pool.CopyFrom(ctx, pgx.Identifier{"search_log"},
		[]string{"tenant_id", "at", "token_id", "principal", "via", "query", "mode", "filters", "results", "took_ms"}, pgx.CopyFromRows(rows))
	return err
}

func (s *Store) SearchLog(ctx context.Context, tenantID string, since time.Time, limit int) ([]SearchEntry, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT at, token_id, principal, via, query, mode, filters, results, took_ms
		FROM search_log WHERE tenant_id = $1 AND at >= $2 ORDER BY at DESC, id DESC LIMIT $3`, tenantID, since, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SearchEntry{}
	for rows.Next() {
		var e SearchEntry
		if err := rows.Scan(&e.At, &e.TokenID, &e.Principal, &e.Via, &e.Query, &e.Mode, &e.Filters, &e.Results, &e.TookMS); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) SearchStats(ctx context.Context, tenantID string, since time.Time, slowMS int64) (total, empty, slow int64, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE results = 0), count(*) FILTER (WHERE took_ms > $3)
		FROM search_log WHERE tenant_id = $1 AND at >= $2`, tenantID, since, slowMS).Scan(&total, &empty, &slow)
	return
}

func (s *Store) PruneSearchLog(ctx context.Context, before time.Time) (int64, error) {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM search_log WHERE at < $1`, before)
	return tag.RowsAffected(), err
}
