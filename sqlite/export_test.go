package sqlite

import "testing"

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
