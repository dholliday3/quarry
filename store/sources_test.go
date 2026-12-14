package store_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/store"
)

// A source is deleted in chunks; however many it takes, nothing of it is
// left, and another source is untouched.
func TestDeleteSourceInChunks(t *testing.T) {
	defer store.SetDeleteChunk(3)()
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	ctx := context.Background()
	gone, kept := testenv.Source(t, e, "push", "gone"), testenv.Source(t, e, "push", "kept")
	var evs []connector.Event
	for i := range 10 {
		evs = append(evs, connector.Upsert{Doc: connector.Document{ExternalID: fmt.Sprint(i), Title: "T", Text: "text", ACL: []string{acl.Public}}})
	}
	for _, src := range []string{gone.ID, kept.ID} {
		if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src, evs); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.DeleteSource(ctx, "another-tenant", gone.ID); err != store.ErrNotFound {
		t.Fatalf("deleting across tenants: %v", err)
	}
	if err := st.DeleteSource(ctx, testenv.Tenant, gone.ID); err != nil {
		t.Fatal(err)
	}
	count := func(sql, src string) (n int) {
		if err := st.Pool.QueryRow(ctx, sql, src).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	for src, want := range map[string]int{gone.ID: 0, kept.ID: 10} {
		if n := count(`SELECT count(*) FROM documents WHERE source_id = $1`, src); n != want {
			t.Errorf("source %s: %d documents, want %d", src, n, want)
		}
		if n := count(`SELECT count(*) FROM passages WHERE source_id = $1`, src); n != want {
			t.Errorf("source %s: %d passages, want %d", src, n, want)
		}
	}
	if _, err := st.GetSource(ctx, testenv.Tenant, gone.ID); err != store.ErrNotFound {
		t.Errorf("the source row is still there: %v", err)
	}
}
