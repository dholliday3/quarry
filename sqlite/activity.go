package sqlite

import (
	"context"
	"database/sql"
	"time"

	"github.com/dholliday3/quarry/store"
)

var _ store.Activity = (*DB)(nil)

func (db *DB) RecordSyncRun(ctx context.Context, tenantID string, r store.SyncRun) error {
	return db.write(ctx, func(tx *sql.Tx, _ *change) error {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO sync_runs (tenant_id, source_id, started_at, finished_at, error, batches, upserted, unchanged, deleted, failed)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			tenantID, r.SourceID, r.Started.UnixMilli(), r.Finished.UnixMilli(), r.Error, r.Batches, r.Upserted, r.Unchanged, r.Deleted, r.Failed); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM sync_runs WHERE source_id = ?1 AND id NOT IN (
			SELECT id FROM sync_runs WHERE source_id = ?1 ORDER BY finished_at DESC, id DESC LIMIT ?2)`, r.SourceID, store.KeepSyncRuns)
		return err
	})
}

func (db *DB) SyncRuns(ctx context.Context, tenantID, sourceID string, limit int) ([]store.SyncRun, error) {
	rows, err := db.r.QueryContext(ctx, `
		SELECT source_id, started_at, finished_at, error, batches, upserted, unchanged, deleted, failed
		FROM sync_runs WHERE tenant_id = ? AND (? = '' OR source_id = ?)
		ORDER BY finished_at DESC, id DESC LIMIT ?`, tenantID, sourceID, sourceID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.SyncRun{}
	for rows.Next() {
		var r store.SyncRun
		var started, finished int64
		if err := rows.Scan(&r.SourceID, &started, &finished, &r.Error, &r.Batches, &r.Upserted, &r.Unchanged, &r.Deleted, &r.Failed); err != nil {
			return nil, err
		}
		r.Started, r.Finished = time.UnixMilli(started).UTC(), time.UnixMilli(finished).UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

func (db *DB) LogSearches(ctx context.Context, tenantID string, entries []store.SearchEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return db.write(ctx, func(tx *sql.Tx, _ *change) error {
		ins, err := tx.PrepareContext(ctx, `INSERT INTO search_log (tenant_id, at, token_id, principal, via, query, mode, filters, results, took_ms)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return err
		}
		defer ins.Close()
		for _, e := range entries {
			if _, err := ins.ExecContext(ctx, tenantID, e.At.UnixMilli(), e.TokenID, e.Principal, e.Via, e.Query, e.Mode, e.Filters, e.Results, e.TookMS); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *DB) SearchLog(ctx context.Context, tenantID string, since time.Time, limit int) ([]store.SearchEntry, error) {
	rows, err := db.r.QueryContext(ctx, `
		SELECT at, token_id, principal, via, query, mode, filters, results, took_ms
		FROM search_log WHERE tenant_id = ? AND at >= ? ORDER BY at DESC, id DESC LIMIT ?`, tenantID, since.UnixMilli(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []store.SearchEntry{}
	for rows.Next() {
		var e store.SearchEntry
		var at int64
		if err := rows.Scan(&at, &e.TokenID, &e.Principal, &e.Via, &e.Query, &e.Mode, &e.Filters, &e.Results, &e.TookMS); err != nil {
			return nil, err
		}
		e.At = time.UnixMilli(at).UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

func (db *DB) SearchStats(ctx context.Context, tenantID string, since time.Time, slowMS int64) (total, empty, slow int64, err error) {
	err = db.r.QueryRowContext(ctx, `SELECT count(*), coalesce(sum(results = 0), 0), coalesce(sum(took_ms > ?3), 0)
		FROM search_log WHERE tenant_id = ?1 AND at >= ?2`, tenantID, since.UnixMilli(), slowMS).Scan(&total, &empty, &slow)
	return
}

// PruneSearchLog deletes searches before the time, a chunk per transaction.
func (db *DB) PruneSearchLog(ctx context.Context, before time.Time) (int64, error) {
	var total int64
	err := db.inChunks(ctx, func(tx *sql.Tx, _ *change) (int, error) {
		res, err := tx.ExecContext(ctx, `DELETE FROM search_log WHERE id IN (
			SELECT id FROM search_log WHERE at < ? LIMIT ?)`, before.UnixMilli(), deleteChunk)
		if err != nil {
			return 0, err
		}
		n, err := res.RowsAffected()
		total += n
		return int(n), err
	})
	return total, err
}
