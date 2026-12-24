package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/model"
)

const sourceCols = `id, tenant_id, kind, name, config, cursor, last_sync_at, last_error,
	lease_until IS NOT NULL AND lease_until > now(), sync_requested_at IS NOT NULL, content_mode`

func scanSource(row pgx.Row) (model.Source, error) {
	var src model.Source
	var cfg []byte
	var mode string
	err := row.Scan(&src.ID, &src.TenantID, &src.Kind, &src.Name, &cfg, &src.Cursor,
		&src.LastSyncAt, &src.LastError, &src.Syncing, &src.SyncRequested, &mode)
	src.ContentMode = model.ContentMode(mode)
	src.Config = json.RawMessage(cfg)
	return src, err
}

// CreateSource adds a source. Names are unique in a tenant.
func (s *Store) CreateSource(ctx context.Context, src model.Source) (model.Source, error) {
	if src.ID == "" {
		src.ID = randomID("src_", 6)
	}
	if len(src.Config) == 0 {
		src.Config = json.RawMessage("{}")
	}
	if src.ContentMode == "" {
		src.ContentMode = model.Full
	}
	_, err := s.Pool.Exec(ctx, `INSERT INTO sources (id, tenant_id, kind, name, config, content_mode, sync_requested_at) VALUES ($1, $2, $3, $4, $5, $6, now())`,
		src.ID, src.TenantID, src.Kind, src.Name, []byte(src.Config), string(src.ContentMode))
	if isUnique(err) {
		return src, ErrConflict
	}
	if err != nil {
		return src, err
	}
	return s.GetSource(ctx, src.TenantID, src.ID)
}

// UpdateSource replaces a source's name and config, and with resync
// starts it over; see Backend. Group members the source wrote in a
// namespace it may no longer define (model.MayDefineGroup: a namespace
// dropped from group_namespaces, or the one named like the source after a
// rename) are removed in the same transaction, so narrowing applies at
// once. A push source's lease is ended too when its name or config
// changes, so a push still running under the old permissions is fenced
// out rather than writing members back.
func (s *Store) UpdateSource(ctx context.Context, tenantID, id, name string, config json.RawMessage, resync bool) (model.Source, error) {
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}
	err := s.Tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE sources SET name = $3, config = $4,
				cursor = CASE WHEN $5 THEN '' ELSE cursor END,
				lease_run = CASE WHEN $5 OR (kind = 'push' AND (name <> $3 OR config <> $4)) THEN lease_run + 1 ELSE lease_run END,
				lease_until = CASE WHEN $5 OR (kind = 'push' AND (name <> $3 OR config <> $4)) THEN NULL ELSE lease_until END,
				lease_holder = CASE WHEN $5 OR (kind = 'push' AND (name <> $3 OR config <> $4)) THEN '' ELSE lease_holder END,
				sync_requested_at = CASE WHEN $5 AND kind <> 'push' THEN COALESCE(sync_requested_at, now()) ELSE sync_requested_at END,
				failures = CASE WHEN $5 THEN 0 ELSE failures END,
				failed_at = CASE WHEN $5 THEN NULL ELSE failed_at END
			WHERE tenant_id = $1 AND id = $2`, tenantID, id, name, []byte(config), resync)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		src, err := scanSource(tx.QueryRow(ctx, `SELECT `+sourceCols+` FROM sources WHERE id = $1`, id))
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT DISTINCT grp FROM group_members WHERE source_id = $1`, id)
		if err != nil {
			return err
		}
		groups, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		var gone []string
		for _, g := range groups {
			if !model.MayDefineGroup(src, g) {
				gone = append(gone, g)
			}
		}
		if len(gone) > 0 {
			_, err = tx.Exec(ctx, `DELETE FROM group_members WHERE source_id = $1 AND grp = ANY($2)`, id, gone)
		}
		return err
	})
	if isUnique(err) {
		return model.Source{}, ErrConflict
	}
	if err != nil {
		return model.Source{}, err
	}
	return s.GetSource(ctx, tenantID, id)
}

// ErrConflict is returned when a name is already taken.
var ErrConflict = errorString("already exists")

type errorString string

func (e errorString) Error() string { return string(e) }

func (s *Store) GetSource(ctx context.Context, tenantID, id string) (model.Source, error) {
	src, err := scanSource(s.Pool.QueryRow(ctx, `SELECT `+sourceCols+` FROM sources WHERE tenant_id = $1 AND id = $2`, tenantID, id))
	return src, notFound(err)
}

func (s *Store) ListSources(ctx context.Context, tenantID string) ([]model.Source, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+sourceCols+` FROM sources WHERE tenant_id = $1 ORDER BY name`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	return out, rows.Err()
}

// deleteChunk is how many documents one transaction of DeleteSource
// removes, with their passages.
var deleteChunk = 1000

// DeleteSource removes a source and everything it brought in. Its documents
// go first, in chunks of short transactions, so a large source neither
// holds locks nor builds one huge transaction while searches and other
// syncs run; each takes its passages with it (ON DELETE CASCADE), so a
// delete stopped part way never leaves a document without its passages,
// which a later sync would take to be unchanged. The source row goes last,
// with anything written meanwhile.
func (s *Store) DeleteSource(ctx context.Context, tenantID, id string) error {
	for {
		// The ids are looked up through documents_source and the rows
		// deleted by primary key; IN (subquery) can plan as a scan of the
		// whole table for every chunk.
		tag, err := s.Pool.Exec(ctx, `DELETE FROM documents WHERE id = ANY(ARRAY(
			SELECT id FROM documents WHERE tenant_id = $1 AND source_id = $2 LIMIT $3))`, tenantID, id, deleteChunk)
		if err != nil {
			return err
		}
		if tag.RowsAffected() < int64(deleteChunk) {
			break
		}
	}
	return s.Tx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM sources WHERE tenant_id = $1 AND id = $2`, tenantID, id)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return err
	})
}

// DocumentCounts returns how many documents each source holds.
func (s *Store) DocumentCounts(ctx context.Context, tenantID string) (map[string]int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT source_id, count(*) FROM documents WHERE tenant_id = $1 GROUP BY source_id`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

// ReadableProbe is how many of a source's documents ReadableSources reads
// in index order before it looks the source up by ACL token instead.
const ReadableProbe = 200

// ReadableSources returns the sources, among those listed (all when among
// is nil), in which some document has one of tokens in its ACL.
//
// It works in two steps, as neither alone is cheap for every source. Most
// sources a person can read in have a readable document among their first
// few, so the first step reads up to ReadableProbe documents of each. A
// source with none there may still have one further on, but then readable
// documents are rare in it, so the second step finds them through the ACL
// index (documents_acl) rather than walking the whole source.
func (s *Store) ReadableSources(ctx context.Context, tenantID string, tokens, among []string) (map[string]bool, error) {
	out := map[string]bool{}
	if len(tokens) == 0 || (among != nil && len(among) == 0) {
		return out, nil
	}
	collect := func(rows pgx.Rows, err error) error {
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			out[id] = true
		}
		return rows.Err()
	}
	var ids []string
	err := s.Pool.QueryRow(ctx, `SELECT coalesce(array_agg(id), '{}') FROM sources
		WHERE tenant_id = $1 AND ($2::text[] IS NULL OR id = ANY($2))`, tenantID, among).Scan(&ids)
	if err != nil {
		return nil, err
	}
	// ids are this tenant's sources, so their documents are too.
	if err := collect(s.Pool.Query(ctx, `SELECT s.id FROM unnest($1::text[]) AS s(id)
		WHERE EXISTS (SELECT 1 FROM (SELECT d.acl FROM documents d WHERE d.source_id = s.id
		    ORDER BY d.source_id, d.external_id LIMIT $3) f
		  WHERE f.acl && $2::text[])`, ids, tokens, ReadableProbe)); err != nil {
		return nil, err
	}
	var rest []string
	for _, id := range ids {
		if !out[id] {
			rest = append(rest, id)
		}
	}
	if len(rest) == 0 {
		return out, nil
	}
	err = collect(s.Pool.Query(ctx, `SELECT DISTINCT d.source_id FROM documents d
		WHERE d.acl && $1::text[] AND d.source_id = ANY($2)`, tokens, rest))
	return out, err
}

// RequestSync asks for a run as soon as any server is free; see Backend.
func (s *Store) RequestSync(ctx context.Context, tenantID, id string, now bool) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE sources SET sync_requested_at = COALESCE(sync_requested_at, now()),
			failures = CASE WHEN $3 THEN 0 ELSE failures END
		WHERE tenant_id = $1 AND id = $2`, tenantID, id, now)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// RetryAfter is how long a failed source first waits before its next
// run. The wait doubles with each failure, up to the interval. A variable
// for tests.
var RetryAfter = 5 * time.Second

// DueSources lists sources to sync now: requested, or not synced within
// interval. A source whose last run failed is due once its wait is over,
// however recent its last good run: the failed one may have been asked for.
// So is one whose lease lapsed: only a run cut short leaves its lease
// behind. Push sources are never due; they receive events instead.
func (s *Store) DueSources(ctx context.Context, interval time.Duration) ([]model.Source, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT `+sourceCols+` FROM sources
		WHERE kind <> 'push'
		  AND (lease_until < now() OR (lease_until IS NULL AND CASE WHEN failures = 0
		    THEN sync_requested_at IS NOT NULL OR last_sync_at IS NULL OR last_sync_at < now() - $1::interval
		    ELSE failed_at < now() - LEAST($1::interval, $2::interval * power(2, LEAST(failures, 30) - 1)) END))
		ORDER BY sync_requested_at NULLS LAST, last_sync_at NULLS FIRST`, interval.String(), RetryAfter.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	return out, rows.Err()
}

// BeginSync takes the source's lease for ttl. It returns the run's fence,
// or ErrFenced when another run holds the lease. A run whose write is under
// way holds the source's row, and its lease with it however long the write
// takes: that is answered at once too, not waited for.
func (s *Store) BeginSync(ctx context.Context, sourceID, holder string, ttl time.Duration) (Fence, string, error) {
	var run int64
	var cursor string
	err := s.Pool.QueryRow(ctx, `
		UPDATE sources SET lease_holder = $2, lease_run = lease_run + 1,
			lease_until = now() + $3::interval, sync_requested_at = NULL
		WHERE id = (SELECT id FROM sources WHERE id = $1 AND (lease_until IS NULL OR lease_until < now())
			FOR NO KEY UPDATE SKIP LOCKED)
		RETURNING lease_run, cursor`, sourceID, holder, ttl.String()).Scan(&run, &cursor)
	if err == pgx.ErrNoRows {
		return Fence{}, "", ErrFenced
	}
	return Fence{SourceID: sourceID, Run: run}, cursor, err
}

// RenewSync extends a run's lease; ErrFenced means it was lost. It may wait
// for a write of the same run, so the new end counts from when it is set.
func (s *Store) RenewSync(ctx context.Context, f Fence, ttl time.Duration) error {
	tag, err := s.Pool.Exec(ctx, `WITH mine AS MATERIALIZED (
			SELECT id FROM sources WHERE id = $1 AND lease_run = $2 AND lease_until IS NOT NULL FOR NO KEY UPDATE)
		UPDATE sources s SET lease_until = clock_timestamp() + $3::interval FROM mine WHERE s.id = mine.id`, f.SourceID, f.Run, ttl.String())
	if err == nil && tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return err
}

// SaveCursor records progress for a run that still holds its lease.
func (s *Store) SaveCursor(ctx context.Context, f Fence, cursor string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE sources SET cursor = $3
		WHERE id = $1 AND lease_run = $2 AND lease_until IS NOT NULL`, f.SourceID, f.Run, cursor)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return err
}

// EndSync releases the lease and records the outcome.
func (s *Store) EndSync(ctx context.Context, f Fence, runErr error) error {
	msg := ""
	if runErr != nil {
		msg = runErr.Error()
	}
	_, err := s.Pool.Exec(ctx, `UPDATE sources SET lease_until = NULL, lease_holder = '',
			last_sync_at = CASE WHEN $3 = '' THEN now() ELSE last_sync_at END, last_error = $3,
			failures = CASE WHEN $3 = '' THEN 0 ELSE failures + 1 END,
			failed_at = CASE WHEN $3 = '' THEN NULL ELSE now() END
		WHERE id = $1 AND lease_run = $2`, f.SourceID, f.Run, msg)
	return err
}

// StopSync releases the lease of a run its server stopped; see Backend.
func (s *Store) StopSync(ctx context.Context, f Fence) error {
	_, err := s.Pool.Exec(ctx, `UPDATE sources SET lease_until = NULL, lease_holder = '', sync_requested_at = COALESCE(sync_requested_at, now())
		WHERE id = $1 AND lease_run = $2`, f.SourceID, f.Run)
	return err
}

// RecordPush marks a push source as fresh.
func (s *Store) RecordPush(ctx context.Context, sourceID string) error {
	_, err := s.Pool.Exec(ctx, `UPDATE sources SET last_sync_at = now(), last_error = '' WHERE id = $1`, sourceID)
	return err
}
