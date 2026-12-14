//go:build unix

package sqlite_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/store"
)

func TestFilesAreOwnerOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "quarry.db")
	db := openAt(t, path)
	src := source(t, db, "s")
	put(t, db, store.Fence{}, src.ID, "1", "Plan", "the merger plan", acl.Public)
	for _, p := range []string{path, path + "-wal", path + "-shm"} {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if perm := fi.Mode().Perm(); perm&0o077 != 0 {
			t.Errorf("%s has mode %v; others must not read it", filepath.Base(p), perm)
		}
	}
}
