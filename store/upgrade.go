package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/internal/spaceless"
)

// Meta is a small key-value table for Quarry's own bookkeeping, such as
// which upgrades have run.
type Meta interface {
	// Meta returns the value, or "" when unset.
	Meta(ctx context.Context, key string) (string, error)
	SetMeta(ctx context.Context, key, value string) error
	// ResetCursor makes the source's next sync start from scratch, and asks
	// for that sync now. It takes the lease from any run under way, which
	// could otherwise save its old cursor over the cleared one.
	ResetCursor(ctx context.Context, tenantID, sourceID string) error
	// OtherModels reports whether any of the tenant's passages were
	// embedded by a model other than embedModel.
	OtherModels(ctx context.Context, tenantID, embedModel string) (bool, error)
	// ForgetWrongSizes clears the content hash of the tenant's documents
	// that have a passage embedded by embedModel into a vector of another
	// size than dims, so each is indexed anew when next written, and returns
	// their sources.
	ForgetWrongSizes(ctx context.Context, tenantID, embedModel string, dims int) ([]string, error)
	// IndexSpaceless adds to the keyword index the passages in scripts
	// written without spaces, such as Japanese, that were stored before they
	// were indexed for it, and returns how many. It runs once.
	IndexSpaceless(ctx context.Context) (int64, error)
}

// MetaSpaceless records that IndexSpaceless has run.
const MetaSpaceless = "passages.spaceless"

var _ Meta = (*Store)(nil)

func (s *Store) Meta(ctx context.Context, key string) (string, error) {
	var v string
	err := s.Pool.QueryRow(ctx, `SELECT value FROM quarry_meta WHERE key = $1`, key).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return v, err
}

func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO quarry_meta (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, key, value)
	return err
}

func (s *Store) ResetCursor(ctx context.Context, tenantID, sourceID string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE sources SET cursor = '', sync_requested_at = COALESCE(sync_requested_at, now()),
			lease_run = lease_run + 1, lease_until = NULL, lease_holder = '', failures = 0
		WHERE tenant_id = $1 AND id = $2`, tenantID, sourceID)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (s *Store) OtherModels(ctx context.Context, tenantID, embedModel string) (bool, error) {
	var other bool
	err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM passages WHERE tenant_id = $1 AND model <> $2)`, tenantID, embedModel).Scan(&other)
	return other, err
}

func (s *Store) ForgetWrongSizes(ctx context.Context, tenantID, embedModel string, dims int) ([]string, error) {
	// In batches of short transactions, each locking documents in the order
	// every write does, so syncs and pushes carry on.
	var top int64
	if err := s.Pool.QueryRow(ctx, `SELECT COALESCE(max(id), 0) FROM passages`).Scan(&top); err != nil {
		return nil, err
	}
	const batch = 5000
	sources := map[string]bool{}
	for lo := int64(0); lo < top; lo += batch {
		rows, err := s.Pool.Query(ctx, `WITH wrong AS (
				SELECT id FROM documents WHERE id IN (
					SELECT document_id FROM passages
					WHERE id > $4 AND id <= $5 AND tenant_id = $1 AND model = $2 AND dims NOT IN (0, $3))
				ORDER BY `+lockOrder+` FOR UPDATE),
			forgotten AS (
				UPDATE documents d SET content_hash = '' FROM wrong WHERE d.id = wrong.id RETURNING d.source_id)
			SELECT DISTINCT source_id FROM forgotten`, tenantID, embedModel, dims, lo, lo+batch)
		if err != nil {
			return nil, err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("look for vectors of another size in passages %d-%d: %w", lo, lo+batch, err)
		}
		for _, id := range ids {
			sources[id] = true
		}
	}
	return slices.Sorted(maps.Keys(sources)), nil
}

func (s *Store) IndexSpaceless(ctx context.Context) (int64, error) {
	if done, err := s.Meta(ctx, MetaSpaceless); err != nil || done == "done" {
		return 0, err
	}
	var top int64
	if err := s.Pool.QueryRow(ctx, `SELECT COALESCE(max(id), 0) FROM passages`).Scan(&top); err != nil {
		return 0, err
	}
	const batch = 1000
	var indexed int64
	for lo := int64(0); lo < top; lo += batch {
		var ids []int64
		var grams []string
		var id int64
		var text string
		rows, err := s.Pool.Query(ctx, `SELECT id, text FROM passages WHERE id > $1 AND id <= $2 AND grams = '' AND text ~ '`+spaceless.PostgresClass+`'`, lo, lo+batch)
		if err == nil {
			_, err = pgx.ForEachRow(rows, []any{&id, &text}, func() error {
				ids, grams = append(ids, id), append(grams, spaceless.Index(text))
				return nil
			})
		}
		if err != nil {
			return indexed, fmt.Errorf("look for text without spaces in passages %d-%d: %w", lo, lo+batch, err)
		}
		if len(ids) == 0 {
			continue
		}
		n, err := s.updatePassages(ctx, ids, `UPDATE passages p SET grams = n.grams FROM unnest($1::bigint[], $2::text[]) AS n(id, grams) WHERE p.id = n.id`, ids, grams)
		if err != nil {
			return indexed, fmt.Errorf("index text without spaces in passages %d-%d: %w", lo, lo+batch, err)
		}
		indexed += n
	}
	if indexed > 0 {
		if _, err := s.Pool.Exec(ctx, `VACUUM (ANALYZE) passages`); err != nil {
			return indexed, fmt.Errorf("vacuum passages: %w", err)
		}
	}
	return indexed, s.SetMeta(ctx, MetaSpaceless, "done")
}

// updatePassages runs an update of the passages named, with their documents
// locked first in the order every write locks them, so it and a permission
// change never wait for each other.
func (s *Store) updatePassages(ctx context.Context, ids []int64, sql string, args ...any) (n int64, err error) {
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT id FROM documents WHERE id IN (SELECT document_id FROM passages WHERE id = ANY($1))
			ORDER BY `+lockOrder+` FOR UPDATE`, ids); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, sql, args...)
		n = tag.RowsAffected()
		return err
	})
	return n, err
}

const metaPassageMeta = "passages.updated_at_author"

// BackfillPassageMeta copies each document's update time and author onto
// its passages, for passages written before passages carried them. It runs
// once, in batches of short transactions so searches and syncs carry on,
// then vacuums so the vector index drops the old row versions.
func (s *Store) BackfillPassageMeta(ctx context.Context) (int64, error) {
	if done, err := s.Meta(ctx, metaPassageMeta); err != nil || done == "done" {
		return 0, err
	}
	var top int64
	if err := s.Pool.QueryRow(ctx, `SELECT COALESCE(max(id), 0) FROM passages`).Scan(&top); err != nil {
		return 0, err
	}
	const batch = 5000
	var updated int64
	for lo := int64(0); lo < top; lo += batch {
		rows, err := s.Pool.Query(ctx, `SELECT p.id FROM passages p JOIN documents d ON d.id = p.document_id
			WHERE p.id > $1 AND p.id <= $2 AND (p.updated_at <> d.updated_at OR p.author <> d.author)`, lo, lo+batch)
		var ids []int64
		if err == nil {
			ids, err = pgx.CollectRows(rows, pgx.RowTo[int64])
		}
		var n int64
		if err == nil && len(ids) > 0 {
			n, err = s.updatePassages(ctx, ids, `UPDATE passages p SET updated_at = d.updated_at, author = d.author
				FROM documents d WHERE d.id = p.document_id AND p.id = ANY($1)`, ids)
		}
		if err != nil {
			return updated, fmt.Errorf("backfill passages %d-%d: %w", lo, lo+batch, err)
		}
		updated += n
	}
	if updated > 0 {
		if _, err := s.Pool.Exec(ctx, `VACUUM (ANALYZE) passages`); err != nil {
			return updated, fmt.Errorf("vacuum passages: %w", err)
		}
	}
	return updated, s.SetMeta(ctx, metaPassageMeta, "done")
}
