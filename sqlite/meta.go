package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"

	"github.com/dholliday3/quarry/internal/spaceless"
	"github.com/dholliday3/quarry/store"
)

var _ store.Meta = (*DB)(nil)

func (db *DB) Meta(ctx context.Context, key string) (string, error) {
	var v string
	err := db.r.QueryRowContext(ctx, `SELECT value FROM quarry_meta WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

func (db *DB) SetMeta(ctx context.Context, key, value string) error {
	_, err := db.plain(ctx, `INSERT INTO quarry_meta (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

func (db *DB) ResetCursor(ctx context.Context, tenantID, sourceID string) error {
	return affected(db.plain(ctx, `UPDATE sources SET cursor = '', sync_requested_at = COALESCE(sync_requested_at, ?),
			lease_run = lease_run + 1, lease_until = NULL, lease_holder = '', failures = 0
		WHERE tenant_id = ? AND id = ?`, nowMS(), tenantID, sourceID))
}

func (db *DB) OtherModels(ctx context.Context, tenantID, embedModel string) (bool, error) {
	var other bool
	err := db.r.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM passages WHERE tenant_id = ? AND model <> ?)`, tenantID, embedModel).Scan(&other)
	return other, err
}

func (db *DB) IndexSpaceless(ctx context.Context) (int64, error) {
	if done, err := db.Meta(ctx, store.MetaSpaceless); err != nil || done == "done" {
		return 0, err
	}
	// In batches of short transactions, so searches and writes carry on.
	const batch = 1000
	var indexed int64
	for last, more := int64(0), true; more; {
		n := int64(0)
		err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
			type passage struct {
				id          int64
				title, text string
			}
			var found []passage
			rows, err := tx.QueryContext(ctx, `SELECT p.id, d.title, p.text FROM passages p JOIN documents d ON d.id = p.document_id
				WHERE p.id > ? ORDER BY p.id LIMIT ?`, last, batch)
			if err != nil {
				return err
			}
			defer rows.Close()
			read := 0
			for rows.Next() {
				var p passage
				if err := rows.Scan(&p.id, &p.title, &p.text); err != nil {
					return err
				}
				read, last = read+1, p.id
				if spaceless.Has(p.title) || spaceless.Has(p.text) {
					found = append(found, p)
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			more = read == batch
			for _, p := range found {
				if _, err := tx.ExecContext(ctx, `DELETE FROM passages_fts WHERE rowid = ?`, p.id); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO passages_fts (rowid, title, text) VALUES (?, ?, ?)`, p.id, ftsText(p.title), ftsText(p.text)); err != nil {
					return err
				}
			}
			n = int64(len(found))
			return nil
		})
		if err != nil {
			return indexed, err
		}
		indexed += n
	}
	return indexed, db.SetMeta(ctx, store.MetaSpaceless, "done")
}

func (db *DB) ForgetWrongSizes(ctx context.Context, tenantID, embedModel string, dims int) ([]string, error) {
	seen := map[string]bool{}
	err := db.write(ctx, func(tx *sql.Tx, _ *change) error {
		rows, err := tx.QueryContext(ctx, `UPDATE documents SET content_hash = '' WHERE tenant_id = ? AND id IN (
				SELECT document_id FROM passages WHERE tenant_id = ? AND model = ? AND dims NOT IN (0, ?))
			RETURNING source_id`, tenantID, tenantID, embedModel, dims)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			seen[id] = true
		}
		return rows.Err()
	})
	return slices.Sorted(maps.Keys(seen)), err
}
