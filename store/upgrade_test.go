package store_test

import (
	"context"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/store"
)

func TestBackfillPassageMeta(t *testing.T) {
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "1", Title: "A", Text: "alpha", Author: "ana", UpdatedAt: 1700000000, ACL: []string{acl.Public}}},
		connector.Upsert{Doc: connector.Document{ExternalID: "2", Title: "B", Text: "beta", ACL: []string{acl.Public}}},
	}); err != nil {
		t.Fatal(err)
	}
	// Passages from before the columns existed.
	if _, err := st.Pool.Exec(ctx, `UPDATE passages SET updated_at = 0, author = ''; DELETE FROM quarry_meta`); err != nil {
		t.Fatal(err)
	}
	n, err := st.BackfillPassageMeta(ctx)
	if err != nil || n != 1 {
		t.Fatalf("backfilled %d, %v", n, err)
	}
	var updated int64
	var author string
	if err := st.Pool.QueryRow(ctx, `SELECT updated_at, author FROM passages WHERE author <> ''`).Scan(&updated, &author); err != nil || updated != 1700000000 || author != "ana" {
		t.Fatalf("passage: %d %q %v", updated, author, err)
	}
	if n, err := st.BackfillPassageMeta(ctx); err != nil || n != 0 {
		t.Fatalf("second run: %d %v", n, err)
	}
}
