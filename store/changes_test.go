package store_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// removals reads a tenant's log from the start and returns the removed
// documents' ids, sorted.
func removals(t *testing.T, st *store.Store, tenantID string) []string {
	t.Helper()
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
	return out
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
		if err := st.PutDocument(ctx, store.Fence{}, document(src.ID, ext), nil, "m"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Pool.Exec(ctx, `DELETE FROM sources WHERE id = $1`, src.ID); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, testenv.Tenant); !slices.Equal(got, want) {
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
	if err := st.PutDocument(ctx, store.Fence{}, d, nil, "m"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DELETE FROM tenants WHERE id = 'gone'`); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, "gone"); !slices.Equal(got, []string{d.ID}) {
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
		if err := st.PutDocument(ctx, store.Fence{}, d, nil, "m"); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(want)
	if err := st.DeleteSource(ctx, testenv.Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if got := removals(t, st, testenv.Tenant); !slices.Equal(got, want) {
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
	p, err = st.Changes(ctx, testenv.Tenant, p.Next, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range p.Changes {
		got = append(got, c.DocumentID)
	}
	if want := []string{slow.ID, model.DocumentID(src.ID, "fast")}; !slices.Equal(got, want) {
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
	if err := st.PutDocument(ctx, store.Fence{}, old, nil, "m"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `DROP TRIGGER documents_log_change ON documents; DROP FUNCTION quarry_log_document_change();
		DROP TABLE document_changes; DROP INDEX documents_url`); err != nil {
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
	if err := st.SetACL(ctx, store.Fence{}, testenv.Tenant, old.ID, []string{"user:ana@example.com"}); err != nil {
		t.Fatal(err)
	}
	p, err := st.Changes(ctx, testenv.Tenant, store.ChangeCursor{}, 10, nil)
	if err != nil || len(p.Changes) != 1 || p.Changes[0].DocumentID != old.ID {
		t.Fatalf("after a write: %+v, %v", p, err)
	}
	var triggers int
	if err := st.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE tgrelid = 'documents'::regclass AND NOT tgisinternal`).Scan(&triggers); err != nil || triggers != 1 {
		t.Errorf("%d triggers on documents, %v", triggers, err)
	}
}
