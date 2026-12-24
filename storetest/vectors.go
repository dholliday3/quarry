package storetest

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// vectorTests check what happens to vectors that cannot be compared.
var vectorTests = []test{
	{"ZeroVectorsMatchNothing", zeroVectors},
	{"VectorsOfAnotherSizeAreRefused", wrongVectorSize},
	{"VectorsOfAPassingSizeAreRebuilt", passingVectorSize},
	{"StoredVectorsOfAnotherSizeAreRebuilt", storedWrongVectorSize},
}

// A stored vector with no direction, or a query with none, leaves every
// score a number and every other match found.
func zeroVectors(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public), doc("2", "???", "!!! ???", acl.Public))
	// As a build that did not check vectors stored them.
	id := model.DocumentID(src.ID, "3")
	if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{
		Doc:      model.Document{ID: id, TenantID: Tenant, SourceID: src.ID, ExternalID: "3", Title: "Zero", ContentHash: "x", ACL: []string{acl.Public}},
		Passages: []model.Passage{{Text: "zero", Embedding: make([]float32, 64)}},
	}}, e.Embedder.Model()); err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string][]string{"north garage": {"Parking"}, "???": {}, "🙂": {}} {
		p, _ := e.Principal(ctx, Tenant, "")
		rs, err := e.Search(ctx, Tenant, p, engine.Request{Query: query, Mode: search.Vector})
		if err != nil {
			t.Fatalf("%q: %v", query, err)
		}
		got := []string{}
		for _, r := range rs {
			got = append(got, r.Title)
			if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
				t.Errorf("%q: %s has score %v", query, r.Title, r.Score)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("%q: got %v, want %v", query, got, want)
		}
	}
	// The index drops them by itself too, whoever stored or asked.
	hits, err := e.Index.Search(ctx, search.Query{TenantID: Tenant, Text: "x", Vector: make([]float32, 64), Model: e.Embedder.Model(),
		Tokens: []string{acl.Public}, Limit: 10, Mode: search.Vector})
	if err != nil || len(hits) != 0 {
		t.Errorf("a zero query vector matched %v, %v", hits, err)
	}
}

// resized gives passages vectors of one size and queries of another.
type resized struct {
	embed.Embedder
	passages, queries int
}

func (r resized) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	return embed.Hash{Dims: r.passages}.EmbedPassages(ctx, texts)
}

func (r resized) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	return embed.Hash{Dims: r.queries}.EmbedQuery(ctx, text)
}

func wrongVectorSize(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	works := e.Embedder
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public))
	e.Embedder = resized{works, 32, 64}
	_, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{
		doc("1", "Parking", "south garage", "user:a@x.com"), doc("2", "Lunch", "salad", acl.Public)})
	if err == nil || !strings.Contains(err.Error(), "32 dimensions but queries 64") {
		t.Fatalf("the push should fail and say why: %v", err)
	}
	// As when embeddings are down, permission changes still applied.
	if got := titles(t, e, "bob@x.com", engine.Request{Query: "garage salad", Mode: search.Keyword}); len(got) != 0 {
		t.Errorf("bob finds %v", got)
	}
	// An endpoint that changed for queries too is believed.
	e.Embedder = resized{works, 32, 32}
	apply(t, e, src.ID, doc("2", "Lunch", "salad", acl.Public))
	salad := engine.Request{Query: "salad", Mode: search.Vector}
	if got := titles(t, e, "", salad); !slices.Equal(got, []string{"Lunch"}) {
		t.Errorf("found %v", got)
	}
}

// failingQueries embeds passages but not queries.
type failingQueries struct{ embed.Embedder }

func (failingQueries) EmbedQuery(context.Context, string) ([]float32, error) {
	return nil, errors.New("down")
}

// Vectors stored in a size the endpoint had for a while, or while it could
// not say its size, are found again after a restart.
func passingVectorSize(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	works := e.Embedder
	restart := func(em embed.Embedder) *engine.Engine {
		n := &engine.Engine{Store: e.Store, Index: e.Index, Embedder: em, Log: e.Log}
		if err := n.Upgrade(ctx, Tenant); err != nil {
			t.Fatal(err)
		}
		return n
	}
	salad := engine.Request{Query: "salad", Mode: search.Vector}
	n := restart(works)
	apply(t, n, src.ID, doc("1", "Parking", "north garage", acl.Public))
	n.Embedder = resized{works, 32, 32}
	apply(t, n, src.ID, doc("2", "Lunch", "salad", acl.Public))
	n = restart(works)
	if got := titles(t, n, "", salad); !slices.Contains(got, "Lunch") {
		t.Errorf("after the size changed and changed back: %v", got)
	}
	n = &engine.Engine{Store: e.Store, Index: e.Index, Embedder: failingQueries{resized{works, 32, 32}}, Log: e.Log}
	apply(t, n, src.ID, doc("3", "Dinner", "salad soup", acl.Public))
	n = restart(works)
	if got := titles(t, n, "", salad); !slices.Contains(got, "Dinner") {
		t.Errorf("after the size could not be checked: %v", got)
	}
}

func storedWrongVectorSize(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public), doc("2", "Lunch", "salad", acl.Public))
	before, err := e.Store.Documents(ctx, Tenant, []string{model.DocumentID(src.ID, "1")}, false)
	if err != nil {
		t.Fatal(err)
	}
	// As a build that did not check sizes stored one.
	d := before[model.DocumentID(src.ID, "1")]
	d.Body = "north garage"
	if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d,
		Passages: []model.Passage{{Text: "Parking north garage", Embedding: embed.Hash{Dims: 32}.One("north garage")}}}}, e.Embedder.Model()); err != nil {
		t.Fatal(err)
	}
	q := engine.Request{Query: "north garage", Mode: search.Vector}
	if got := titles(t, e, "", q); slices.Contains(got, "Parking") {
		t.Fatalf("the test document should start out lost: %v", got)
	}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	if got := titles(t, e, "", q); !slices.Contains(got, "Parking") {
		t.Errorf("after the upgrade vector search finds %v", got)
	}
	after, err := e.Store.Documents(ctx, Tenant, []string{d.ID}, false)
	if err != nil || after[d.ID].ContentHash != d.ContentHash || after[d.ID].VersionHash != d.VersionHash {
		t.Errorf("the document's hashes changed: %+v %v", after[d.ID], err)
	}
}
