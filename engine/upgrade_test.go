package engine_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

func TestUpgradeRebuildsPassagesWithoutCallingSources(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	full := testenv.Source(t, e, "push", "wiki")
	long := strings.Repeat("alpha ", 300) + "the zebra paragraph sits deep inside"
	apply(t, e, full.ID, doc("1", "Long page", long, acl.Public), doc("2", "Short page", "zebra", acl.Public))
	crawled, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "drive", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, crawled.ID, []connector.Event{doc("x", "Crawled", "zebra", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	setCursor(t, e, crawled.ID, "page-9")
	// The first start records the format and rebuilds nothing.
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	// A later release changes the format.
	defer engine.SetPassageFormat("passages-test")()
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	// Full-text documents were rebuilt from stored text: syncing them
	// again now finds them unchanged.
	st := apply(t, e, full.ID, doc("1", "Long page", long, acl.Public), doc("2", "Short page", "zebra", acl.Public))
	if st.Unchanged != 2 || st.Upserted != 0 {
		t.Errorf("after the upgrade the documents should be current: %+v", st)
	}
	if got := find(t, e, "", "zebra", 10); len(got) != 3 {
		t.Errorf("search after the upgrade: %v", got)
	}
	// The index-only source is crawled again from the start.
	src, err := e.Store.GetSource(ctx, testenv.Tenant, crawled.ID)
	if err != nil {
		t.Fatal(err)
	}
	if src.Cursor != "" || !src.SyncRequested {
		t.Errorf("index-only source: cursor %q, sync requested %v", src.Cursor, src.SyncRequested)
	}
	// Running it again does nothing.
	setCursor(t, e, crawled.ID, "page-1")
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	if src, _ := e.Store.GetSource(ctx, testenv.Tenant, crawled.ID); src.Cursor != "page-1" {
		t.Errorf("a second upgrade reset the cursor again")
	}
}

// renamed is the same embedder under another model name, as after a
// change of embedding model.
type renamed struct {
	embed.Embedder
	name string
}

func (r renamed) Model() string { return r.name }

// A new embedding model rebuilds every passage, as a new passage format
// does: vector search compares only vectors of the model queries are
// embedded with.
func TestUpgradeRebuildsPassagesForANewModel(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public))
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	e.Embedder = renamed{e.Embedder, "hash-next"}
	if rs := vectorFind(t, e, "north garage"); len(rs) != 0 {
		t.Fatalf("vectors of the old model matched: %v", titles(rs))
	}
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	if rs := vectorFind(t, e, "north garage"); titles(rs) != "Parking" {
		t.Fatalf("after the upgrade vector search finds %q", titles(rs))
	}
}

// An install that recorded the passage format before the marker named the
// model is taken to use the current model: nothing is rebuilt or crawled
// again.
func TestUpgradeAcceptsTheOlderMarker(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	crawled, err := e.Store.CreateSource(ctx, model.Source{TenantID: testenv.Tenant, Kind: "files", Name: "drive", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, crawled.ID, []connector.Event{doc("x", "Crawled", "zebra", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	setCursor(t, e, crawled.ID, "page-9")
	m := e.Store.(store.Meta)
	if err := m.SetMeta(ctx, "passage_format:"+testenv.Tenant, engine.PassageFormat()); err != nil {
		t.Fatal(err)
	}
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	if src, _ := e.Store.GetSource(ctx, testenv.Tenant, crawled.ID); src.Cursor != "page-9" {
		t.Errorf("the older marker started a crawl from scratch")
	}
	if v, _ := m.Meta(ctx, "passage_format:"+testenv.Tenant); !strings.Contains(v, e.Embedder.Model()) {
		t.Errorf("marker %q does not name the model", v)
	}
}

// The older marker does not name the model, but the passages do: if the
// model changed since they were embedded, they are rebuilt all the same.
func TestTheOlderMarkerDoesNotHideAModelChange(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public))
	m := e.Store.(store.Meta)
	if err := m.SetMeta(ctx, "passage_format:"+testenv.Tenant, engine.PassageFormat()); err != nil {
		t.Fatal(err)
	}
	e.Embedder = renamed{e.Embedder, "hash-next"}
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	if rs := vectorFind(t, e, "north garage"); titles(rs) != "Parking" {
		t.Fatalf("after the upgrade vector search finds %q", titles(rs))
	}
}

func vectorFind(t *testing.T, e *engine.Engine, q string) []engine.Result {
	t.Helper()
	rs, err := e.Search(context.Background(), testenv.Tenant, acl.Anonymous(), engine.Request{Query: q, Mode: search.Vector})
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

func setCursor(t *testing.T, e *engine.Engine, sourceID, cursor string) {
	t.Helper()
	ctx := context.Background()
	f, _, err := e.Store.BeginSync(ctx, sourceID, "test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Store.SaveCursor(ctx, f, cursor); err != nil {
		t.Fatal(err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
}
