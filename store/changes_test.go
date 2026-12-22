package store_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// removals reads a tenant's log from the start and returns the removed
// documents' ids, sorted, waiting up to a few seconds for want: changes
// show once every older write on the server has ended, and other tests may
// be writing.
func removals(t *testing.T, st *store.Store, tenantID string, want []string) []string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		p, err := st.Changes(context.Background(), tenantID, store.ChangeCursor{}, 500, nil)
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
// keys' cascades, which fire the change log's trigger.
func TestCascadesLogRemovals(t *testing.T) {
	ctx := context.Background()
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "push", "s")
	want := []string{model.DocumentID(src.ID, "a"), model.DocumentID(src.ID, "b")}
	slices.Sort(want)
	for _, ext := range []string{"a", "b"} {
		if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, ext)}}, "m"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Pool.Exec(ctx, `DELETE FROM sources WHERE id = $1`, src.ID); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, testenv.Tenant, want); !slices.Equal(got, want) {
		t.Errorf("after deleting the source row: %v, want %v", got, want)
	}

	if err := st.EnsureTenant(ctx, "gone", "Gone"); err != nil {
		t.Fatal(err)
	}
	theirs, err := st.CreateSource(ctx, model.Source{TenantID: "gone", Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	d := document(theirs.ID, "x")
	d.TenantID = "gone"
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, "m"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DELETE FROM tenants WHERE id = 'gone'`); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, "gone", []string{d.ID}); !slices.Equal(got, []string{d.ID}) {
		t.Errorf("after deleting the tenant row: %v", got)
	}
}

// DeleteSource in chunks logs every document.
func TestChunkedDeleteSourceLogsEveryDocument(t *testing.T) {
	defer store.SetDeleteChunk(2)()
	ctx := context.Background()
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "push", "s")
	var want []string
	for i := range 5 {
		d := document(src.ID, fmt.Sprint(i))
		want = append(want, d.ID)
		if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, "m"); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(want)
	if err := st.DeleteSource(ctx, testenv.Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, testenv.Tenant, want); !slices.Equal(got, want) {
		t.Errorf("removed %v, want %v", got, want)
	}
}

// A sequence number is taken when a row is written, not when its
// transaction commits. A reader must not step past an entry still to
// commit under a lower number: it waits until that transaction ends.
func TestChangesWaitForOpenTransactions(t *testing.T) {
	ctx := context.Background()
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "push", "s")
	slow := document(src.ID, "slow")
	tx, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO documents (id, tenant_id, source_id, external_id, title, content_hash, acl)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, slow.ID, slow.TenantID, slow.SourceID, slow.ExternalID, slow.Title, slow.ContentHash, slow.ACL); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "fast", Title: "Fast", Text: "fast", ACL: []string{acl.Public}}}}); err != nil {
		t.Fatal(err)
	}
	p, err := st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Changes) != 0 {
		t.Fatalf("read past a transaction still open: %+v", p.Changes)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Now both show, the slow one first: other tests' writes may hold the
	// log back a moment longer.
	want := []string{slow.ID, model.DocumentID(src.ID, "fast")}
	var got []string
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		after, err := st.Changes(ctx, testenv.Tenant, p.Next, 10, nil)
		if err != nil {
			t.Fatal(err)
		}
		got = nil
		for _, c := range after.Changes {
			got = append(got, c.DocumentID)
		}
		if len(got) >= len(want) {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("after the commit: %v, want %v", got, want)
	}
}

// A database from before the change log gains it on start, and starting
// again changes nothing.
func TestDatabaseGainsTheChangeLog(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	old := document(src.ID, "old")
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: old}}, "m"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DROP TRIGGER documents_log_change ON documents; DROP FUNCTION quarry_log_document_change();
		DROP TABLE document_changes; DROP INDEX documents_url_hash`); err != nil {
		t.Fatal(err)
	}
	st.Close()
	for range 2 {
		if st, err = store.Open(ctx, url, 2); err != nil {
			t.Fatal(err)
		}
		p, err := st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil)
		if err != nil || len(p.Changes) != 0 {
			t.Fatalf("a new log: %+v, %v", p, err)
		}
		st.Close()
	}
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.SetACLs(ctx, store.Fence{}, testenv.Tenant, map[string][]string{old.ID: {"user:ana@example.com"}}); err != nil {
		t.Fatal(err)
	}
	var p store.ChangePage
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline) && len(p.Changes) == 0; time.Sleep(10 * time.Millisecond) {
		if p, err = st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(p.Changes) != 1 || p.Changes[0].DocumentID != old.ID {
		t.Fatalf("after a write: %+v", p)
	}
	var triggers int
	if err := st.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE tgrelid = 'documents'::regclass AND NOT tgisinternal`).Scan(&triggers); err != nil || triggers != 1 {
		t.Errorf("%d triggers on documents, %v", triggers, err)
	}
}

// A url has no length limit: a long one is written and found, and a
// database already holding one still starts (its url index cannot
// overflow, as a btree entry would past about 2.7 KB).
func TestLongURLs(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	// Random, so Postgres cannot compress it to fit.
	b := make([]byte, 5<<10)
	rand.Read(b)
	long := "https://docs.example/" + hex.EncodeToString(b)
	d := document(src.ID, "long")
	d.URL = long
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, "m"); err != nil {
		t.Fatalf("writing a %d-byte url: %v", len(long), err)
	}
	found := func(st *store.Store) {
		t.Helper()
		got, err := st.LookupURIs(ctx, testenv.Tenant, []string{long, long[:len(long)-1]})
		if err != nil {
			t.Fatal(err)
		}
		if len(got[long]) != 1 || got[long][0].ID != d.ID || len(got) != 1 {
			t.Errorf("looked up a long url: %+v", got)
		}
	}
	found(st)
	// A database that took the url before its index existed.
	if _, err := st.Pool.Exec(ctx, `DROP INDEX documents_url_hash`); err != nil {
		t.Fatal(err)
	}
	d2 := document(src.ID, "long2")
	d2.URL = long + "/2"
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d2}}, "m"); err != nil {
		t.Fatal(err)
	}
	st.Close()
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatalf("starting on a database holding a long url: %v", err)
	}
	defer st.Close()
	found(st)
}

// The log's order is that of the writing transactions' ids, not of their
// commits: an older transaction can write a document after a newer one
// did. Every entry is answered from the document as it is, so the last one
// for it is never a stale state.
func TestChangesAnswerFromTheDocumentNow(t *testing.T) {
	ctx := context.Background()
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "push", "s")
	put := func(text string) {
		t.Helper()
		if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{connector.Upsert{Doc: connector.Document{
			ExternalID: "d", Title: "D", Text: text, URL: "https://wiki.example/d", ACL: []string{acl.Public}}}}); err != nil {
			t.Fatal(err)
		}
	}
	put("first")
	id := model.DocumentID(src.ID, "d")
	// The older transaction takes its id, then a newer one writes and
	// commits, then the older one writes the document and commits.
	older, err := st.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer older.Rollback(ctx)
	if _, err := older.Exec(ctx, `SELECT pg_current_xact_id()`); err != nil {
		t.Fatal(err)
	}
	put("newer")
	if _, err := older.Exec(ctx, `UPDATE documents SET content_hash = 'older', version_hash = 'older', acl = '{user:ana@example.com}' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if err := older.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	stored, err := st.DocStates(ctx, []string{id})
	if err != nil {
		t.Fatal(err)
	}
	now := model.Version(stored[id].VersionHash, stored[id].ACL)
	var all []store.Change
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		all = nil
		var cur store.ChangeCursor
		for {
			p, err := st.Changes(ctx, testenv.Tenant, cur, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			all = append(all, p.Changes...)
			cur = p.Next
			if !p.More {
				break
			}
		}
		if len(all) >= 3 {
			break
		}
	}
	if len(all) != 3 {
		t.Fatalf("%d entries, want 3", len(all))
	}
	for i, c := range all {
		if c.Removed || c.Version() != now {
			t.Errorf("entry %d: %+v, want the version now", i, c)
		}
	}
	// An older entry gives the time of the state it reports.
	if _, err := st.Pool.Exec(ctx, `UPDATE document_changes SET changed_at = changed_at - 100
		WHERE seq = (SELECT min(seq) FROM document_changes)`); err != nil {
		t.Fatal(err)
	}
	p, err := st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Changes) != 1 || p.Changes[0].At != all[2].At {
		t.Errorf("the first entry at %+v, want the time of the last (%d)", p.Changes, all[2].At)
	}
}

// A log written by a build from before the log was released, which kept
// each entry's hash and ACL, is replaced by an empty one on start.
func TestPreReleaseLogIsReplaced(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DROP TABLE document_changes; CREATE TABLE document_changes (
		seq bigserial PRIMARY KEY, xid xid8 NOT NULL DEFAULT pg_current_xact_id(), tenant_id text NOT NULL,
		source_id text NOT NULL, document_id text NOT NULL, uri text NOT NULL, content_hash text NOT NULL,
		acl text[] NOT NULL, removed boolean NOT NULL DEFAULT false, changed_at bigint NOT NULL);
		INSERT INTO document_changes (tenant_id, source_id, document_id, uri, content_hash, acl, changed_at)
		VALUES ('default', 's', 'd', 'u', 'h', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	st.Close()
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var n int
	if err := st.Pool.QueryRow(ctx, `SELECT count(*) FROM document_changes`).Scan(&n); err != nil || n != 0 {
		t.Errorf("%d entries kept, %v", n, err)
	}
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, "a")}}, "m"); err != nil {
		t.Fatalf("writing into the new log: %v", err)
	}
}

// A dump restored into another cluster brings its log, written under
// transaction ids the new cluster has not reached. Cursors into it expire:
// at once, a cursor past every id the database has given out; on the next
// start, every cursor of the log, which is put in order before the entries
// to come and given a new id.
func TestRestoredLogStartsOver(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{"a", "b"} {
		if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, ext)}}, "m"); err != nil {
			t.Fatal(err)
		}
	}
	var before store.ChangePage
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline) && len(before.Changes) < 2; time.Sleep(10 * time.Millisecond) {
		if before, err = st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(before.Changes) != 2 {
		t.Fatalf("before: %+v", before)
	}
	// As if written by a cluster far ahead of this one.
	const ahead = 1 << 40
	if _, err := st.Pool.Exec(ctx, `UPDATE document_changes SET xid = ($1::bigint + seq)::text::xid8`, int64(ahead)); err != nil {
		t.Fatal(err)
	}
	past := before.Next
	past.TX = ahead + 100
	if _, err := st.Changes(ctx, testenv.Tenant, past, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor past every transaction: %v", err)
	}
	st.Close()
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Changes(ctx, testenv.Tenant, before.Next, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor of the log before: %v", err)
	}
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, "c")}}, "m"); err != nil {
		t.Fatal(err)
	}
	var got []string
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline) && len(got) < 3; time.Sleep(10 * time.Millisecond) {
		p, err := st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil)
		if err != nil {
			t.Fatal(err)
		}
		if p.Next.Log == before.Next.Log {
			t.Fatal("the log kept its id")
		}
		got = nil
		for _, c := range p.Changes {
			got = append(got, c.DocumentID)
		}
	}
	if want := []string{model.DocumentID(src.ID, "a"), model.DocumentID(src.ID, "b"), model.DocumentID(src.ID, "c")}; !slices.Equal(got, want) {
		t.Errorf("after the restore: %v, want %v", got, want)
	}
}

// A migration's transaction can take its id early (the schema's first
// write does) and check the log only after another server has written to
// it under a later id. That is not a restore: the log keeps its id and its
// order.
func TestMigrationBesideWritesKeepsTheLog(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, "a")}}, "m"); err != nil {
		t.Fatal(err)
	}
	logID := func() string {
		t.Helper()
		var id string
		if err := st.Pool.QueryRow(ctx, `SELECT value FROM quarry_meta WHERE key = $1`, store.MetaChangeLogID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	before := logID()

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// The migration's transaction has its id...
	if _, err := tx.Exec(ctx, `SELECT pg_current_xact_id()`); err != nil {
		t.Fatal(err)
	}
	// ...another server writes and commits under a later one...
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, "b")}}, "m"); err != nil {
		t.Fatal(err)
	}
	// ...and then the migration runs.
	if err := store.MigrateIn(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if after := logID(); after != before {
		t.Errorf("the log started over: id %s, was %s", after, before)
	}
	var zeroed int
	if err := st.Pool.QueryRow(ctx, `SELECT count(*) FROM document_changes WHERE xid = '0'`).Scan(&zeroed); err != nil {
		t.Fatal(err)
	}
	if zeroed != 0 {
		t.Errorf("%d entries were put before the rest", zeroed)
	}
}

// changesOf reads a tenant's log from the cursor, waiting up to a few
// seconds for n entries (see removals).
func changesOf(t *testing.T, st *store.Store, after store.ChangeCursor, n int) store.ChangePage {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		p, err := st.Changes(context.Background(), testenv.Tenant, after, 500, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Changes) >= n || time.Now().After(deadline) {
			return p
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A database whose cluster fingerprint changed (restored into another
// cluster or database, or onto a new timeline) starts its log over: a new
// id, so every cursor into it expires, with its entries kept.
func TestMovedDatabaseStartsTheLogOver(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, "a")}}, "m"); err != nil {
		t.Fatal(err)
	}
	before := changesOf(t, st, store.ChangeCursor{}, 1)
	var recorded string
	if err := st.Pool.QueryRow(ctx, `SELECT value FROM quarry_meta WHERE key = $1`, store.MetaCluster).Scan(&recorded); err != nil {
		t.Fatalf("no fingerprint recorded: %v", err)
	}
	if !strings.Contains(recorded, "database=") || strings.Contains(recorded, "database=;") {
		t.Fatalf("fingerprint %q", recorded)
	}
	st.Close()
	// Reopened as it is: the same log.
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatal(err)
	}
	if p := changesOf(t, st, before.Next, 0); p.Next.Log != before.Next.Log {
		t.Fatalf("the log started over on a plain restart")
	}
	// As if this were another cluster's copy.
	if _, err := st.Pool.Exec(ctx, `UPDATE quarry_meta SET value = regexp_replace(value, 'database=[0-9]+', 'database=1')
		WHERE key = $1`, store.MetaCluster); err != nil {
		t.Fatal(err)
	}
	st.Close()
	if st, err = store.Open(ctx, url, 2); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.Changes(ctx, testenv.Tenant, before.Next, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor of the log before the move: %v", err)
	}
	after := changesOf(t, st, store.ChangeCursor{}, 1)
	if after.Next.Log == before.Next.Log || len(after.Changes) != 1 {
		t.Errorf("after the move: %+v", after)
	}
	var now string
	if err := st.Pool.QueryRow(ctx, `SELECT value FROM quarry_meta WHERE key = $1`, store.MetaCluster).Scan(&now); err != nil || now != recorded {
		t.Errorf("fingerprint now %q, %v; want %q", now, err, recorded)
	}
}

// An older copy restored over the same database keeps the log's id and
// gives its sequence numbers out again. A cursor from the newer copy is
// answered expired: at once, past every number given out, and once the
// log has grown past it again, by the other entry at its place.
func TestOlderCopyExpiresNewerCursors(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	st, err := store.Open(ctx, url, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	src, err := st.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{"a", "b", "c"} {
		if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, ext)}}, "m"); err != nil {
			t.Fatal(err)
		}
	}
	// A page of two: the cursor is at an entry.
	var page store.ChangePage
	changesOf(t, st, store.ChangeCursor{}, 3)
	if page, err = st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 2, nil); err != nil || !page.More || page.Next.Mark == "" {
		t.Fatalf("a page of two: %+v, %v", page, err)
	}
	newer := page.Next
	// The older copy: the first entry, and the sequence where it stood.
	if _, err := st.Pool.Exec(ctx, `DELETE FROM documents WHERE id <> $1`, model.DocumentID(src.ID, "a")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DELETE FROM document_changes WHERE seq > (SELECT min(seq) FROM document_changes)`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `SELECT setval(pg_get_serial_sequence('document_changes', 'seq'), (SELECT max(seq) FROM document_changes))`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Changes(ctx, testenv.Tenant, newer, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor past the older copy's log: %v", err)
	}
	for _, ext := range []string{"d", "e", "f"} {
		if err := st.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, ext)}}, "m"); err != nil {
			t.Fatal(err)
		}
	}
	changesOf(t, st, store.ChangeCursor{}, 4)
	if _, err := st.Changes(ctx, testenv.Tenant, newer, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
		t.Errorf("a cursor whose place holds another entry now: %v", err)
	}
}

// Where the pg_control functions may not be executed, the fingerprint is
// the database's oid alone, and the start goes on.
func TestFingerprintWithoutControlFunctions(t *testing.T) {
	ctx := context.Background()
	url := testdb.URL(t)
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var super bool
	if err := conn.QueryRow(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&super); err != nil {
		t.Fatal(err)
	}
	full := func(tx pgx.Tx) string {
		fp, err := store.ClusterFingerprint(ctx, tx)
		if err != nil {
			t.Fatal(err)
		}
		return fp
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if fp := full(tx); strings.Contains(fp, "=;") || strings.HasSuffix(fp, "=") {
		t.Errorf("a part missing as %v: %q", map[bool]string{true: "superuser", false: "this user"}[super], fp)
	}
	if !super {
		t.Skip("taking the pg_control functions away needs a superuser")
	}
	// All undone with the transaction.
	b := make([]byte, 4)
	rand.Read(b)
	role := "quarry_probe_" + hex.EncodeToString(b)
	for _, q := range []string{`CREATE ROLE ` + role,
		`REVOKE EXECUTE ON FUNCTION pg_control_system() FROM PUBLIC`,
		`REVOKE EXECUTE ON FUNCTION pg_control_checkpoint() FROM PUBLIC`,
		`SET LOCAL ROLE ` + role} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	fp := full(tx)
	if !strings.HasPrefix(fp, "system=;timeline=;database=") || strings.HasSuffix(fp, "database=") {
		t.Errorf("without the pg_control functions: %q", fp)
	}
}
