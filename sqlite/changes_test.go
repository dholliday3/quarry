package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
)

// removals reads a tenant's log from the start and returns the removed
// documents' ids, sorted, waiting up to a few seconds for want: changes
// show once every older write on the server has ended, and other tests may
// be writing.
func removals(t *testing.T, db *sqlite.DB, tenantID string, want []string) []string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		p, err := db.Changes(context.Background(), tenantID, store.ChangeCursor{}, 500, nil)
		if err != nil {
			t.Fatal(err)
		}
		out := []string{}
		for _, c := range p.Changes {
			if c.Removed {
				out = append(out, c.DocumentID)
			}
		}
		slices.Sort(out)
		if slices.Equal(out, want) || time.Now().After(deadline) {
			return out
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Deleting a source or a tenant row removes its documents by the foreign
// keys' cascades, which fire the change log's trigger (foreign keys are on
// for every connection Open makes). recursive_triggers stays off: it only
// matters to a trigger whose own writes fire triggers, or to REPLACE, and
// documents are written with ON CONFLICT DO UPDATE, which fires the update
// trigger.
func TestCascadesLogRemovals(t *testing.T) {
	ctx := context.Background()
	db := open(t)
	src := source(t, db, "s")
	a := put(t, db, store.Fence{}, src.ID, "a", "A", "alpha", acl.Public)
	b := put(t, db, store.Fence{}, src.ID, "b", "B", "beta", acl.Public)
	if err := db.ExecRaw(ctx, `DELETE FROM sources WHERE id = ?`, src.ID); err != nil {
		t.Fatal(err)
	}
	want := []string{a, b}
	slices.Sort(want)
	if got := removals(t, db, tenant, want); !slices.Equal(got, want) {
		t.Errorf("after deleting the source row: %v, want %v", got, want)
	}

	if err := db.EnsureTenant(ctx, "gone", "Gone"); err != nil {
		t.Fatal(err)
	}
	theirs, err := db.CreateSource(ctx, model.Source{TenantID: "gone", Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	d := model.Document{ID: model.DocumentID(theirs.ID, "x"), TenantID: "gone", SourceID: theirs.ID, ExternalID: "x",
		Title: "X", ContentHash: "h", ACL: []string{acl.Public}}
	if err := db.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, "m"); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecRaw(ctx, `DELETE FROM tenants WHERE id = 'gone'`); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, db, "gone", []string{d.ID}); !slices.Equal(got, []string{d.ID}) {
		t.Errorf("after deleting the tenant row: %v", got)
	}
}

// DeleteSource in chunks logs every document.
func TestChunkedDeleteSourceLogsEveryDocument(t *testing.T) {
	sqlite.SetDeleteChunk(t, 2)
	db := open(t)
	src := source(t, db, "s")
	var want []string
	for i := range 5 {
		want = append(want, put(t, db, store.Fence{}, src.ID, fmt.Sprint(i), "T", "text", acl.Public))
	}
	slices.Sort(want)
	if err := db.DeleteSource(context.Background(), tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, db, tenant, want); !slices.Equal(got, want) {
		t.Errorf("removed %v, want %v", got, want)
	}
}

// A file from before the change log gains it on open, and opening again
// changes nothing.
func TestFileGainsTheChangeLog(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	db := openAt(t, path)
	src := source(t, db, "s")
	old := put(t, db, store.Fence{}, src.ID, "old", "Old", "text", acl.Public)
	db.Close()
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`DROP TRIGGER documents_log_insert; DROP TRIGGER documents_log_update; DROP TRIGGER documents_log_delete;
		DROP TABLE document_changes; DROP INDEX documents_url`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	for range 2 {
		db = openAt(t, path)
		p, err := db.Changes(ctx, tenant, store.ChangeCursor{}, 10, nil)
		if err != nil || len(p.Changes) != 0 {
			t.Fatalf("a new log: %+v, %v", p, err)
		}
		db.Close()
	}
	db = openAt(t, path)
	if _, err := db.SetACLs(ctx, store.Fence{}, tenant, map[string][]string{old: {"user:ana@example.com"}}); err != nil {
		t.Fatal(err)
	}
	p, err := db.Changes(ctx, tenant, store.ChangeCursor{}, 10, nil)
	if err != nil || len(p.Changes) != 1 || p.Changes[0].DocumentID != old {
		t.Fatalf("after a write: %+v, %v", p, err)
	}
	var triggers int
	raw, _ = sql.Open("sqlite", "file:"+path)
	defer raw.Close()
	if err := raw.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'documents'`).Scan(&triggers); err != nil || triggers != 3 {
		t.Errorf("%d triggers on documents, %v", triggers, err)
	}
}

// A log written by a build from before the log was released, which kept
// each entry's hash and ACL, is replaced by an empty one on open.
func TestPreReleaseLogIsReplaced(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	db := openAt(t, path)
	db.Close()
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`DROP TABLE document_changes; CREATE TABLE document_changes (
		seq INTEGER PRIMARY KEY AUTOINCREMENT, tenant_id TEXT NOT NULL, source_id TEXT NOT NULL, document_id TEXT NOT NULL,
		uri TEXT NOT NULL, content_hash TEXT NOT NULL, acl TEXT NOT NULL, removed INTEGER NOT NULL DEFAULT 0, changed_at INTEGER NOT NULL);
		INSERT INTO document_changes (tenant_id, source_id, document_id, uri, content_hash, acl, changed_at)
		VALUES ('` + tenant + `', 's', 'd', 'u', 'h', '[]', 1)`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	db = openAt(t, path)
	src := source(t, db, "s")
	id := put(t, db, store.Fence{}, src.ID, "a", "A", "alpha", acl.Public)
	p, err := db.Changes(ctx, tenant, store.ChangeCursor{}, 10, nil)
	if err != nil || len(p.Changes) != 1 || p.Changes[0].DocumentID != id {
		t.Fatalf("after replacing the log: %+v, %v", p, err)
	}
}

// A file from before documents had a version hash gains the column on
// open, empty for the documents it holds.
func TestFileGainsVersionHashes(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	db := openAt(t, path)
	src := source(t, db, "s")
	id := put(t, db, store.Fence{}, src.ID, "a", "A", "alpha", acl.Public)
	db.Close()
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`DROP TRIGGER documents_log_insert; DROP TRIGGER documents_log_update; DROP TRIGGER documents_log_delete;
		ALTER TABLE documents DROP COLUMN version_hash`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	for range 2 {
		db = openAt(t, path)
		docs, err := db.Documents(ctx, tenant, []string{id}, false)
		if err != nil || docs[id].ID != id || docs[id].VersionHash != "" {
			t.Fatalf("after adding the column: %+v, %v", docs, err)
		}
		db.Close()
	}
}

// A file restored from an older copy keeps its log's id but gives out its
// seqs again, to other entries. A cursor from the newer file is answered
// expired: at once (past every seq the copy gave out), and once the log
// has grown past it again (its place holds another entry); never read on
// past the entries written since the restore.
func TestRestoredFileExpiresNewerCursors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "quarry.db")
	db, err := sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureTenant(ctx, tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src := source(t, db, "s")
	put(t, db, store.Fence{}, src.ID, "a", "A", "alpha", acl.Public)
	// A copy of the file as it is now, taken while it is closed.
	db.Close()
	backup := filepath.Join(dir, "backup")
	if err := os.Mkdir(backup, 0o700); err != nil {
		t.Fatal(err)
	}
	copyFiles(t, dir, backup)
	if db, err = sqlite.Open(ctx, path, sqlite.Options{}); err != nil {
		t.Fatal(err)
	}
	put(t, db, store.Fence{}, src.ID, "b", "B", "beta", acl.Public)
	put(t, db, store.Fence{}, src.ID, "c", "C", "gamma", acl.Public)
	p, err := db.Changes(ctx, tenant, store.ChangeCursor{}, 500, nil)
	if err != nil || len(p.Changes) != 3 {
		t.Fatalf("before the restore: %+v, %v", p, err)
	}
	newer := p.Next
	db.Close()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		os.Remove(path + suffix)
	}
	copyFiles(t, backup, dir)
	db = openAt(t, path)
	if _, err := db.Changes(ctx, tenant, newer, 500, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor past the restored log: %v, want expired", err)
	}
	// The restored log gives the newer file's seqs out again.
	for _, ext := range []string{"d", "e", "f"} {
		put(t, db, store.Fence{}, src.ID, ext, ext, ext, acl.Public)
	}
	if _, err := db.Changes(ctx, tenant, newer, 500, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor whose place holds another entry now: %v, want expired", err)
	}
	all, err := db.Changes(ctx, tenant, store.ChangeCursor{}, 500, nil)
	if err != nil || len(all.Changes) != 4 || all.Next.Log != newer.Log {
		t.Fatalf("from the start: %+v, %v", all, err)
	}
	// Cursors of the restored log read on.
	if p, err := db.Changes(ctx, tenant, all.Next, 500, nil); err != nil || len(p.Changes) != 0 {
		t.Errorf("at the end of the restored log: %+v, %v", p, err)
	}
}

// copyFiles copies the files of one directory into another.
func copyFiles(t *testing.T, from, to string) {
	t.Helper()
	entries, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.Type().IsRegular() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(from, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, e.Name()), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
