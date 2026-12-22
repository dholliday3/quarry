package engine_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/store"
)

// parallel is an embedder with n requests in flight, recording how many
// passages each call brings it.
type parallel struct {
	embed.Embedder
	n     int
	calls *[]int
}

func (p parallel) Requests() int { return p.n }

func (p parallel) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	*p.calls = append(*p.calls, len(texts))
	return p.Embedder.EmbedPassages(ctx, texts)
}

// countingDeletes records how many documents each delete names.
type countingDeletes struct {
	*store.Store
	calls *[]int
}

func (c countingDeletes) DeleteDocuments(ctx context.Context, f store.Fence, tenantID, sourceID string, ids []string) (int64, error) {
	*c.calls = append(*c.calls, len(ids))
	return c.Store.DeleteDocuments(ctx, f, tenantID, sourceID, ids)
}

// Short documents reach the embedder enough at a time to fill all its
// requests, and deletes in a row share a transaction; both keep the order
// of the events around them.
func TestShortDocumentsAndDeletesAreBatched(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	var embedded, deleted []int
	// The query cache a server puts in front passes the number on.
	e.Embedder = embed.CacheQueries(parallel{e.Embedder, 3, &embedded}, 10, 0)
	e.Store = countingDeletes{e.Store.(*store.Store), &deleted}
	var evs []connector.Event
	for i := range 400 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprint("Note ", i), "short", acl.Public))
	}
	for i := range 300 {
		evs = append(evs, connector.Delete{ExternalID: fmt.Sprint(i)})
	}
	evs = append(evs, doc("0", "Note 0", "back again", acl.Public))
	st := apply(t, e, src.ID, evs...)
	if st.Upserted != 401 || st.Deleted != 300 {
		t.Fatalf("%+v", st)
	}
	if got := fmt.Sprint(embedded); got != "[192 192 16 1]" {
		t.Errorf("passages per embedding call: %s", got)
	}
	if got := fmt.Sprint(deleted); got != "[300]" {
		t.Errorf("documents per delete: %s", got)
	}
	if ids, err := e.Store.ExternalIDs(context.Background(), src.ID); err != nil || len(ids) != 101 {
		t.Errorf("%d documents left, want 101 (%v)", len(ids), err)
	}
}
