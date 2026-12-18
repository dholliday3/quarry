package sqlite

import (
	"context"
	"testing"

	msqlite "modernc.org/sqlite"
)

// SetDeleteChunk makes large deletes go a few rows at a time for a test.
func SetDeleteChunk(t testing.TB, n int) {
	old := deleteChunk
	deleteChunk = n
	t.Cleanup(func() { deleteChunk = old })
}

// HoldWriter takes the writer lock as a write would, until release.
func (db *DB) HoldWriter() (release func()) {
	db.wlock <- struct{}{}
	return func() { <-db.wlock }
}

// LimitLength caps the strings and blobs the writer's connection takes, as
// SQLITE_LIMIT_LENGTH does, so a test can write a value too big to store.
func (db *DB) LimitLength(t testing.TB, n int) {
	c, err := db.w.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := msqlite.Limit(c, sqliteLimitLength, n); err != nil {
		t.Fatal(err)
	}
}

// sqliteLimitLength is SQLITE_LIMIT_LENGTH.
const sqliteLimitLength = 0

// ExecRaw runs SQL on the writer's connection, with the pragmas Open set
// (foreign keys on), outside the write path: for tests of what the schema
// itself does, such as triggers on a cascade.
func (db *DB) ExecRaw(ctx context.Context, query string, args ...any) error {
	_, err := db.plain(ctx, query, args...)
	return err
}
