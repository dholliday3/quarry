package postgres

import (
	"context"
	"testing"

	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/store"
)

func indexExists(t *testing.T, st *store.Store, name string) bool {
	t.Helper()
	var ok bool
	if err := st.Pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_indexes
		WHERE schemaname = current_schema() AND indexname = $1)`, name).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

// Open learns the indexed embedding sizes from the index names, and keeps
// only the keyword index it searches with.
func TestOpenReadsSizesFromIndexesAndDropsTheUnusedKeywordIndex(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, testdb.URL(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	first, err := Open(ctx, st.Pool, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.EnsureDims(ctx, 64); err != nil {
		t.Fatal(err)
	}
	if first.BM25 {
		// As if the server had run without pg_search before.
		if _, err := st.Pool.Exec(ctx, `CREATE INDEX passages_fts ON passages USING gin (to_tsvector('english', title || ' ' || text))`); err != nil {
			t.Fatal(err)
		}
	}
	ix, err := Open(ctx, st.Pool, false)
	if err != nil {
		t.Fatal(err)
	}
	if !ix.dims[64] || len(ix.dims) != 1 {
		t.Errorf("indexed sizes %v, want 64", ix.dims)
	}
	if ix.BM25 && indexExists(t, st, "passages_fts") {
		t.Error("with pg_search the full-text index is kept")
	}
	if !ix.BM25 && (!indexExists(t, st, "passages_fts") || indexExists(t, st, "passages_bm25")) {
		t.Error("without pg_search the full-text index is the keyword index")
	}
}
