package sqlite

import (
	"context"
	"database/sql"
	"errors"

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
