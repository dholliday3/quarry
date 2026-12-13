package engine_test

import (
	"context"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

type fakeFetcher struct {
	doc   connector.Document
	calls int
}

func (f *fakeFetcher) Fetch(_ context.Context, id string) (connector.Document, error) {
	f.calls++
	if id != f.doc.ExternalID {
		return connector.Document{}, connector.ErrGone
	}
	return f.doc, nil
}

func TestIndexOnlyStoresNoBodyAndFetchesLive(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "live", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if src.ContentMode != model.IndexOnly {
		t.Fatalf("mode %q", src.ContentMode)
	}
	live := &fakeFetcher{doc: connector.Document{ExternalID: "a.md", Title: "Plan", Text: "the live text", ACL: []string{acl.Public}}}
	e.LiveFetch = func(context.Context, model.Source) (connector.Fetcher, error) { return live, nil }
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "a.md", Title: "Plan", Text: "the indexed text about planning", ACL: []string{acl.Public}}},
	}); err != nil {
		t.Fatal(err)
	}
	docs, _ := e.Store.Documents(ctx, testenv.Tenant, []string{model.DocumentID(src.ID, "a.md")}, true)
	if d := docs[model.DocumentID(src.ID, "a.md")]; d.Body != "" {
		t.Fatalf("index-only source kept the body: %q", d.Body)
	}
	p := acl.Anonymous()
	rs, err := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "planning"})
	if err != nil || len(rs) != 1 || rs[0].Passages[0].Text == "" {
		t.Fatalf("search should still return passages: %+v %v", rs, err)
	}
	d, err := e.Fetch(ctx, testenv.Tenant, p, rs[0].DocumentID)
	if err != nil || d.Body != "the live text" {
		t.Fatalf("fetch: %q %v", d.Body, err)
	}
	e.Fetch(ctx, testenv.Tenant, p, rs[0].DocumentID)
	if live.calls != 1 {
		t.Fatalf("second fetch should use the cache, calls=%d", live.calls)
	}
}

func TestIndexOnlyFetchChecksTheSourcesCurrentACL(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src, _ := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "live", ContentMode: model.IndexOnly})
	live := &fakeFetcher{doc: connector.Document{ExternalID: "a.md", Title: "Plan", Text: "now private", ACL: []string{"user:a@x.com"}}}
	e.LiveFetch = func(context.Context, model.Source) (connector.Fetcher, error) { return live, nil }
	e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "a.md", Title: "Plan", Text: "was public", ACL: []string{acl.Public}}},
	})
	id := model.DocumentID(src.ID, "a.md")
	b, _ := e.Principal(ctx, testenv.Tenant, "b@x.com")
	if _, err := e.Fetch(ctx, testenv.Tenant, b, id); err != store.ErrNotFound {
		t.Fatalf("source now restricts it; got %v", err)
	}
	a, _ := e.Principal(ctx, testenv.Tenant, "a@x.com")
	if d, err := e.Fetch(ctx, testenv.Tenant, a, id); err != nil || d.Body != "now private" {
		t.Fatalf("a should read it: %v", err)
	}
}

func TestFullModeKeepsTheBody(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "1", Title: "Kept", Text: "stored text", ACL: []string{acl.Public}}},
	})
	d, err := e.Fetch(ctx, testenv.Tenant, acl.Anonymous(), model.DocumentID(src.ID, "1"))
	if err != nil || d.Body != "stored text" {
		t.Fatalf("%q %v", d.Body, err)
	}
}

func TestMinSimilarityDropsWeakVectorMatches(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "1", Title: "Parking", Text: "Visitors park on level two.", ACL: []string{acl.Public}}},
	})
	e.Embedder = embed.Hash{Dims: 64, MinSim: 0.99}
	if rs, err := e.Search(ctx, testenv.Tenant, acl.Anonymous(), engine.Request{Query: "parking", Mode: search.Vector}); err != nil || len(rs) != 0 {
		t.Fatalf("weak vector match should be dropped: %v %v", titles(rs), err)
	}
	if rs, _ := e.Search(ctx, testenv.Tenant, acl.Anonymous(), engine.Request{Query: "parking", Mode: search.Hybrid}); titles(rs) != "Parking" {
		t.Fatalf("keyword side should still find it: %v", titles(rs))
	}
}
