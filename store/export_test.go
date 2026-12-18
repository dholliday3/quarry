package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// MigrateIn runs the migration in a transaction the test holds.
func MigrateIn(ctx context.Context, tx pgx.Tx) error { return migrateIn(ctx, tx) }

// SetDeleteChunk shrinks DeleteSource's chunks for a test.
func SetDeleteChunk(n int) func() {
	old := deleteChunk
	deleteChunk = n
	return func() { deleteChunk = old }
}

// ClusterFingerprint is clusterFingerprint, for a test.
func ClusterFingerprint(ctx context.Context, tx pgx.Tx) (string, error) {
	return clusterFingerprint(ctx, tx)
}
