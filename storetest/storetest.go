// Package storetest is the behaviour every storage backend must share: the
// same documents, permissions, deletes, fences and records, checked through
// the engine and through the backend's own search index. Each backend runs
// it with a function that builds a fresh engine on it.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// Tenant is the tenant every test writes to; the factory must create it.
const Tenant = "default"

// Factory builds an engine on a fresh, empty backend whose tenant Tenant
// exists. Its Index must search what its Store holds as soon as a write
// returns.
type Factory func(t testing.TB) *engine.Engine

type test struct {
	name string
	fn   func(*testing.T, *engine.Engine)
}

// Run runs every check against the backend f builds.
func Run(t *testing.T, f Factory) {
	tests := []test{
		{"PermissionsInEveryMode", permissionsInEveryMode},
		{"NoTokensSeeNothing", noTokensSeeNothing},
		{"UnchangedSkippedAndACLChangesApply", unchangedSkippedAndACLChangesApply},
		{"ACLNarrowingAppliesToEveryMode", aclNarrowing},
		{"PermissionsNarrowWhileEmbeddingsAreDown", narrowingWithoutEmbeddings},
		{"LaterEventsApplyWhileEmbeddingsAreDown", laterEventsWithoutEmbeddings},
		{"RefusedPassagesAreFoundByKeyword", refusedPassages},
		{"AHungEmbedderLeavesKeywords", hungEmbedder},
		{"SetACLEventChangesOnlyTheACL", setACLEvent},
		{"RetainRangeAndDelete", retainRangeAndDelete},
		{"DeletingASourceLeavesNoTrace", deletingASource},
		{"ReplacingADocumentReplacesItsPassages", replacingADocument},
		{"SourceFilter", sourceFilter},
		{"DateAndAuthorFilters", dateAndAuthorFilters},
		{"RecencyBoost", recencyBoost},
		{"TenantsAndModelsDoNotMix", tenantsAndModels},
		{"QueryTextIsNotSyntax", queryTextIsNotSyntax},
		{"FetchHidesWhatYouCannotSee", fetchHides},
		{"StaleFenceIsRefused", staleFence},
		{"UpdatingASourceStartsItOver", updatingASource},
		{"ResettingACursorEndsTheRunUnderWay", resettingACursor},
		{"NarrowingAPushSourceDropsItsGroups", narrowingGroups},
		{"ReadableSources", readableSources},
		{"WriteAfterEndSyncIsFenced", writeAfterEndSync},
		{"SetACLStaysInTenant", setACLStaysInTenant},
		{"Records", records},
		{"SyncHistoryAndSearchLog", activity},
		{"ContentModeIsKept", contentModeIsKept},
		{"FailedSourcesBackOff", failedSourcesBackOff},
		{"CrashedRunIsDue", crashedRunIsDue},
		{"ALapsedLeaseIsFreeToTake", lapsedLease},
		{"StoppedRunIsDueWithoutAFailure", stoppedRunIsDue},
		{"ConcurrentSearchAndWrites", concurrentSearchAndWrites},
		{"UpgradeYieldsToConcurrentChanges", upgradeYields},
		{"ZeroMinSimilarityDropsOppositeMatches", zeroMinSimilarity},
		{"UnstorableIDsAreSkipped", unstorableIDs},
	}
	tests = append(tests, changeTests...)
	tests = append(tests, vectorTests...)
	tests = append(tests, rankingTests...)
	tests = append(tests, tokenTests...)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { tc.fn(t, f(t)) })
	}
}

var modes = []search.Mode{search.Hybrid, search.Keyword, search.Vector}

func doc(id, title, text string, tokens ...string) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: title, Text: text, ACL: tokens}}
}

func source(t testing.TB, e *engine.Engine, name string) model.Source {
	t.Helper()
	src, err := e.Store.CreateSource(context.Background(), model.Source{TenantID: Tenant, Kind: "push", Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

func apply(t testing.TB, e *engine.Engine, src string, evs ...connector.Event) engine.Stats {
	t.Helper()
	st, err := e.Apply(context.Background(), store.Fence{}, Tenant, src, evs)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// titles searches through the engine as who and returns sorted titles.
func titles(t testing.TB, e *engine.Engine, who string, r engine.Request) []string {
	t.Helper()
	ctx := context.Background()
	p, err := e.Principal(ctx, Tenant, who)
	if err != nil {
		t.Fatal(err)
	}
	rs, err := e.Search(ctx, Tenant, p, r)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, x := range rs {
		out = append(out, x.Title)
	}
	sort.Strings(out)
	return out
}

// indexTitles asks the index directly, without the engine's final
// permission check, so a leak in the index itself shows.
func indexTitles(t testing.TB, e *engine.Engine, mode search.Mode, text string, tokens []string, sources ...string) []string {
	t.Helper()
	ctx := context.Background()
	q := search.Query{TenantID: Tenant, Text: text, Model: e.Embedder.Model(), Tokens: tokens, SourceIDs: sources, Limit: 30, Mode: mode}
	if mode != search.Keyword {
		v, err := e.Embedder.EmbedQuery(ctx, text)
		if err != nil {
			t.Fatal(err)
		}
		q.Vector = v
	}
	hits, err := e.Index.Search(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, h := range hits {
		ids = append(ids, h.DocumentID)
	}
	docs, err := e.Store.Documents(ctx, Tenant, ids, false)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	out := []string{}
	for _, h := range hits {
		if d, ok := docs[h.DocumentID]; ok && !seen[d.ID] {
			seen[d.ID] = true
			out = append(out, d.Title)
		}
	}
	sort.Strings(out)
	return out
}

func tokensOf(t testing.TB, e *engine.Engine, who string) []string {
	t.Helper()
	p, err := e.Principal(context.Background(), Tenant, who)
	if err != nil {
		t.Fatal(err)
	}
	return p.Tokens
}

func permissionsInEveryMode(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID,
		doc("1", "Travel policy", "Book economy flights for travel under six hours.", acl.Public),
		doc("2", "Salary bands", "Engineering salary bands for travel staff.", "group:docs:hr"),
		doc("3", "Ana's notes", "Flights to Lisbon for the offsite travel.", "user:Ana@Example.com"),
		connector.Group{Group: "group:docs:hr", Members: []string{"Hana@Example.com"}},
	)
	cases := []struct {
		who  string
		want []string
	}{
		{"", []string{"Travel policy"}},
		{"bob@example.com", []string{"Travel policy"}},
		{"hana@example.com", []string{"Salary bands", "Travel policy"}},
		{"ana@example.com", []string{"Ana's notes", "Travel policy"}},
	}
	for _, mode := range modes {
		for _, c := range cases {
			if got := titles(t, e, c.who, engine.Request{Query: "travel", Mode: mode}); !slices.Equal(got, c.want) {
				t.Errorf("engine %s as %q: got %v, want %v", mode, c.who, got, c.want)
			}
			if got := indexTitles(t, e, mode, "travel", tokensOf(t, e, c.who)); !slices.Equal(got, c.want) {
				t.Errorf("index %s as %q: got %v, want %v", mode, c.who, got, c.want)
			}
		}
	}
}

func noTokensSeeNothing(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Travel policy", "travel", acl.Public))
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "travel", nil); len(got) != 0 {
			t.Errorf("%s: no tokens found %v", mode, got)
		}
	}
}

func unchangedSkippedAndACLChangesApply(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	ev := doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com")
	if st := apply(t, e, src.ID, ev); st.Upserted != 1 {
		t.Fatalf("%+v", st)
	}
	if st := apply(t, e, src.ID, ev); st.Unchanged != 1 {
		t.Fatalf("expected unchanged, got %+v", st)
	}
	for _, mode := range modes {
		if got := titles(t, e, "b@x.com", engine.Request{Query: "roadmap", Mode: mode}); len(got) != 0 {
			t.Fatalf("%s: b sees %v before sharing", mode, got)
		}
	}
	apply(t, e, src.ID, doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com", "domain:x.com"))
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "roadmap", tokensOf(t, e, "b@x.com")); !slices.Equal(got, []string{"Roadmap"}) {
			t.Errorf("%s: after sharing b sees %v", mode, got)
		}
	}
}

func aclNarrowing(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Roadmap", "Next year's roadmap", acl.Public))
	apply(t, e, src.ID, doc("1", "Roadmap", "Next year's roadmap", "user:ana@example.com"))
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "roadmap", tokensOf(t, e, "bob@example.com")); len(got) != 0 {
			t.Errorf("%s: after unsharing the index still shows bob %v", mode, got)
		}
	}
}

// faultyEmbedder is down, or refuses texts holding a word.
type faultyEmbedder struct {
	embed.Embedder
	down   error
	refuse string
}

func (f faultyEmbedder) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	if f.down != nil {
		return nil, f.down
	}
	out, err := f.Embedder.EmbedPassages(ctx, texts)
	for i, t := range texts {
		if strings.Contains(t, f.refuse) {
			out[i] = nil
		}
	}
	return out, err
}

// A run that cannot embed still takes documents away from people who lost
// them, whether or not their text changed too, and gives no one the old
// text of a document whose next version they may read.
func narrowingWithoutEmbeddings(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID,
		doc("1", "Salary bands", "salary table", acl.Public),
		doc("2", "Salary review", "salary draft", acl.Public),
		doc("3", "Salary notes", "salary names", "user:cfo@x.com"))
	e.Embedder = faultyEmbedder{Embedder: e.Embedder, down: errors.New("quota exhausted")}
	_, err := e.Apply(context.Background(), store.Fence{}, Tenant, src.ID, []connector.Event{
		doc("1", "Salary bands", "salary table", "user:cfo@x.com"),
		doc("2", "Salary review", "salary draft, second version", "user:cfo@x.com"),
		doc("3", "Salary notes", "salary, names removed", acl.Public),
	})
	if err == nil {
		t.Fatal("the run should fail, to be tried again")
	}
	q := engine.Request{Query: "salary", Mode: search.Keyword}
	if got := titles(t, e, "bob@x.com", q); len(got) != 0 {
		t.Errorf("bob still finds %v", got)
	}
	if got := titles(t, e, "cfo@x.com", q); len(got) != 3 {
		t.Errorf("the cfo should still find all three: %v", got)
	}
}

// Text that cannot be embedded holds back none of the deletes and
// permission changes after it, and a new ACL for text not yet stored opens
// the stored text to nobody new.
func laterEventsWithoutEmbeddings(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	eng := connector.Group{Group: "group:docs:eng", Members: []string{"bob@x.com"}}
	apply(t, e, src.ID, eng,
		doc("1", "Salary one", "salary", acl.Public), doc("2", "Salary two", "salary", acl.Public),
		doc("3", "Salary three", "salary", acl.Public), doc("4", "Salary four", "salary", eng.Group),
		doc("5", "Salary five", "salary with names", "user:cfo@x.com"))
	works := e.Embedder
	e.Embedder = faultyEmbedder{Embedder: works, down: errors.New("quota exhausted")}
	eng.Members = nil
	events := []connector.Event{
		doc("new", "Lunch", "salad", acl.Public),
		connector.SetACL{ExternalID: "1", ACL: []string{"user:cfo@x.com"}},
		connector.Delete{ExternalID: "2"},
		doc("3", "Salary three", "salary", "user:cfo@x.com"),
		eng,
		doc("5", "Salary five", "salary, names removed", "user:cfo@x.com"),
		connector.SetACL{ExternalID: "5", ACL: []string{acl.Public}},
	}
	if _, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, events); err == nil || !strings.Contains(err.Error(), "quota exhausted") {
		t.Fatalf("the run should fail for the embeddings, to be tried again: %v", err)
	}
	q := engine.Request{Query: "salary", Mode: search.Keyword}
	if got := titles(t, e, "bob@x.com", q); len(got) != 0 {
		t.Errorf("bob still finds %v", got)
	}
	if got := titles(t, e, "cfo@x.com", q); len(got) != 3 {
		t.Errorf("the cfo should find one, three and five: %v", got)
	}
	e.Embedder = works
	apply(t, e, src.ID, events...)
	if got := titles(t, e, "bob@x.com", q); !slices.Equal(got, []string{"Salary five"}) {
		t.Errorf("once embeddings work bob finds %v", got)
	}
}

// A passage the embedding model refuses is stored without a vector, and
// holds back nothing else in the run.
func refusedPassages(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("old", "Old", "gone soon", acl.Public))
	e.Embedder = faultyEmbedder{Embedder: e.Embedder, refuse: "0x9f"}
	st := apply(t, e, src.ID, doc("dump", "Hex dump", "0x9f 0x3c", acl.Public), doc("1", "Parking", "north garage", acl.Public),
		connector.Delete{ExternalID: "old"})
	if st.Upserted != 2 || st.Deleted != 1 || st.Failed != 0 {
		t.Fatalf("%+v", st)
	}
	if got := titles(t, e, "", engine.Request{Query: "0x9f dump", Mode: search.Keyword}); !slices.Equal(got, []string{"Hex dump"}) {
		t.Errorf("keyword search finds %v", got)
	}
	if got := titles(t, e, "", engine.Request{Query: "north garage", Mode: search.Vector}); !slices.Equal(got, []string{"Parking"}) {
		t.Errorf("vector search finds %v", got)
	}
}

// hung is an embedder that accepts a query and never answers.
type hung struct{ embed.Embedder }

func (hung) EmbedQuery(ctx context.Context, _ string) ([]float32, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func hungEmbedder(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public))
	e.Embedder = hung{e.Embedder}
	e.Limits.EmbedQuery = 50 * time.Millisecond
	if got := titles(t, e, "", engine.Request{Query: "garage"}); !slices.Equal(got, []string{"Parking"}) {
		t.Errorf("found %v", got)
	}
}

// A SetACL event (a prune's permission refresh) changes a stored
// document's ACL in every search mode without re-reading its text; an
// unchanged ACL counts as nothing, and an id not stored is ignored.
func setACLEvent(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Roadmap", "Next year's roadmap", acl.Public), doc("2", "Budget", "the budget", acl.Public))
	before, err := e.Store.DocStates(ctx, []string{model.DocumentID(src.ID, "1")})
	if err != nil {
		t.Fatal(err)
	}
	st := apply(t, e, src.ID,
		connector.SetACL{ExternalID: "1", ACL: []string{"user:Ana@Example.com"}},
		connector.SetACL{ExternalID: "2", ACL: []string{acl.Public}},
		connector.SetACL{ExternalID: "missing", ACL: []string{acl.Public}})
	if st.Upserted != 1 || st.Unchanged != 0 || st.Deleted != 0 {
		t.Fatalf("one ACL changed: %+v", st)
	}
	after, err := e.Store.DocStates(ctx, []string{model.DocumentID(src.ID, "1"), model.DocumentID(src.ID, "missing")})
	if err != nil {
		t.Fatal(err)
	}
	a := after[model.DocumentID(src.ID, "1")]
	if !slices.Equal(a.ACL, []string{"user:ana@example.com"}) || a.ContentHash != before[model.DocumentID(src.ID, "1")].ContentHash {
		t.Errorf("stored state %+v", a)
	}
	if _, ok := after[model.DocumentID(src.ID, "missing")]; ok {
		t.Error("an ACL change stored a document")
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "roadmap", []string{acl.Public}); slices.Contains(got, "Roadmap") {
			t.Errorf("%s: the narrowed document is still public: %v", mode, got)
		}
		if got := indexTitles(t, e, mode, "roadmap", tokensOf(t, e, "ana@example.com")); !slices.Contains(got, "Roadmap") {
			t.Errorf("%s: ana cannot find it: %v", mode, got)
		}
	}
	if st := apply(t, e, src.ID, connector.SetACL{ExternalID: "1", ACL: []string{"user:ana@example.com"}}); st.Upserted != 0 {
		t.Errorf("an unchanged ACL counts: %+v", st)
	}
	if _, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{connector.SetACL{ExternalID: "1", ACL: []string{" "}}}); err == nil {
		t.Error("an ACL change naming nobody is refused")
	}
}

func retainRangeAndDelete(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	var evs []connector.Event
	for _, id := range []string{"a1", "a2", "b1", "b2", "B3"} {
		evs = append(evs, doc(id, "Doc "+id, "text "+id, acl.Public))
	}
	// "B3" sorts before "a" byte by byte, so the range must leave it.
	evs = append(evs, connector.RetainRange{From: "a", To: "b", Keep: []string{"a1"}}, connector.Delete{ExternalID: "b2"})
	if st := apply(t, e, src.ID, evs...); st.Deleted != 2 {
		t.Fatalf("%+v", st)
	}
	ids, _ := e.Store.ExternalIDs(context.Background(), src.ID)
	if strings.Join(ids, ",") != "B3,a1,b1" {
		t.Fatalf("left %v", ids)
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "text a2 b2", []string{acl.Public}); slices.Contains(got, "Doc a2") || slices.Contains(got, "Doc b2") {
			t.Errorf("%s: deleted documents still found: %v", mode, got)
		}
	}
}

func deletingASource(t *testing.T, e *engine.Engine) {
	a, b := source(t, e, "a"), source(t, e, "b")
	apply(t, e, a.ID, doc("1", "Alpha", "zebra", acl.Public), connector.Group{Group: "group:a:1", Members: []string{"x@y.com"}})
	apply(t, e, b.ID, doc("1", "Beta", "zebra", acl.Public))
	if err := e.Store.DeleteSource(context.Background(), Tenant, a.ID); err != nil {
		t.Fatal(err)
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "zebra", []string{acl.Public}); !slices.Equal(got, []string{"Beta"}) {
			t.Errorf("%s: %v", mode, got)
		}
	}
	if g, _ := e.Store.GroupsOf(context.Background(), Tenant, "x@y.com"); len(g) != 0 {
		t.Errorf("groups outlived their source: %v", g)
	}
	if err := e.Store.DeleteSource(context.Background(), Tenant, a.ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("second delete: %v", err)
	}
}

func replacingADocument(t *testing.T, e *engine.Engine) {
	src := source(t, e, "s")
	apply(t, e, src.ID, doc("1", "Notes", "giraffe", acl.Public))
	apply(t, e, src.ID, doc("1", "Notes", "elephant", acl.Public))
	if got := indexTitles(t, e, search.Keyword, "giraffe", []string{acl.Public}); len(got) != 0 {
		t.Errorf("old text still found: %v", got)
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "elephant", []string{acl.Public}); !slices.Equal(got, []string{"Notes"}) {
			t.Errorf("%s: new text not found: %v", mode, got)
		}
	}
}

func sourceFilter(t *testing.T, e *engine.Engine) {
	a, b := source(t, e, "a"), source(t, e, "b")
	apply(t, e, a.ID, doc("1", "From A", "otter", acl.Public))
	apply(t, e, b.ID, doc("1", "From B", "otter", acl.Public))
	for _, mode := range modes {
		if got := titles(t, e, "", engine.Request{Query: "otter", Mode: mode, SourceIDs: []string{b.ID}}); !slices.Equal(got, []string{"From B"}) {
			t.Errorf("%s: %v", mode, got)
		}
	}
}

func dated(id, title, text, author string, updated int64) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: title, Text: text, Author: author, UpdatedAt: updated, ACL: []string{acl.Public}}}
}

func dateAndAuthorFilters(t *testing.T, e *engine.Engine) {
	src := source(t, e, "dated")
	day := func(d string) int64 {
		tm, err := time.Parse("2006-01-02", d)
		if err != nil {
			t.Fatal(err)
		}
		return tm.Unix()
	}
	// Many closer matches the filters below rule out.
	var filler []connector.Event
	for i := range 400 {
		filler = append(filler, dated(fmt.Sprint("f", i), "Heron migration notes", fmt.Sprintf("heron migration log %d entry w%d", i, i*7919%1000), "cy", day("2025-01-01")))
	}
	apply(t, e, src.ID, filler...)
	apply(t, e, src.ID,
		dated("1", "Old", "heron migration", "ana", day("2026-01-10")),
		dated("2", "Mid", "heron migration", "bo", day("2026-06-10")),
		dated("3", "New", "heron migration", "ana", day("2026-12-01")),
		dated("4", "Undated", "heron migration", "ana", 0),
	)
	cases := []struct {
		name string
		r    engine.Request
		want []string
	}{
		{"after", engine.Request{UpdatedAfter: "2026-06-01"}, []string{"Mid", "New"}},
		{"range", engine.Request{UpdatedAfter: "2026-02-01", UpdatedBefore: "2026-12-01"}, []string{"Mid"}},
		{"author", engine.Request{Authors: []string{"ana"}}, []string{"New", "Old", "Undated"}},
		{"before", engine.Request{UpdatedAfter: "2025-06-01", UpdatedBefore: "2026-06-10T00:00:00Z"}, []string{"Old"}},
		{"author and date", engine.Request{Authors: []string{"ana"}, UpdatedAfter: "2026-03-01"}, []string{"New"}},
	}
	for _, mode := range modes {
		for _, c := range cases {
			r := c.r
			r.Query, r.Mode = "heron migration", mode
			if got := titles(t, e, "", r); !slices.Equal(got, c.want) {
				t.Errorf("%s %s: got %v, want %v", mode, c.name, got, c.want)
			}
		}
		// The index itself filters, so a narrow filter still finds its match
		// among many better-ranked ones it rules out.
		ctx := context.Background()
		q := search.Query{TenantID: Tenant, Text: "heron migration", Model: e.Embedder.Model(), Tokens: tokensOf(t, e, ""),
			Limit: 3, Mode: mode, Authors: []string{"bo"}}
		if mode != search.Keyword {
			v, err := e.Embedder.EmbedQuery(ctx, q.Text)
			if err != nil {
				t.Fatal(err)
			}
			q.Vector = v
		}
		hits, err := e.Index.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) == 0 {
			t.Errorf("%s: an author filter found nothing in the index", mode)
		}
		for _, h := range hits {
			if h.DocumentID != model.DocumentID(src.ID, "2") {
				t.Errorf("%s: index returned %s for an author filter", mode, h.DocumentID)
			}
		}
		q.Authors, q.UpdatedAfter = nil, day("2026-06-01")
		if hits, err = e.Index.Search(ctx, q); err != nil {
			t.Fatal(err)
		}
		if len(hits) == 0 {
			t.Errorf("%s: a date filter found nothing in the index", mode)
		}
	}
	if _, err := e.Search(context.Background(), Tenant, acl.Anonymous(), engine.Request{Query: "heron", UpdatedAfter: "last week"}); err == nil {
		t.Error("a bad date should be refused")
	}
}

func recencyBoost(t *testing.T, e *engine.Engine) {
	src := source(t, e, "fresh")
	now := time.Now().Unix()
	apply(t, e, src.ID,
		dated("old", "Old plan", "kestrel launch plan", "", now-3*365*24*3600),
		dated("new", "New plan", "kestrel launch plan", "", now-24*3600),
	)
	ctx := context.Background()
	for _, mode := range modes {
		rs, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "kestrel launch plan", Mode: mode, RecencyBoost: 0.3})
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 2 || rs[0].Title != "New plan" {
			t.Errorf("%s: equal matches should put the newer first, got %v", mode, rs)
		}
		// Off by default: the stored order (by id for ties) is kept.
		plain, err := e.Search(ctx, Tenant, acl.Anonymous(), engine.Request{Query: "kestrel launch plan", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if len(plain) != 2 || plain[0].Score == rs[0].Score {
			t.Errorf("%s: no boost asked, but scores look boosted: %v", mode, plain)
		}
	}
}

func activity(t *testing.T, e *engine.Engine) {
	a, ok := e.Store.(store.Activity)
	if !ok {
		t.Fatal("the backend keeps no sync history or search log")
	}
	ctx := context.Background()
	src := source(t, e, "hist")
	base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	for i := range store.KeepSyncRuns + 5 {
		r := store.SyncRun{SourceID: src.ID, Started: base.Add(time.Duration(i) * time.Minute), Upserted: i}
		r.Finished = r.Started.Add(time.Second)
		if i == store.KeepSyncRuns+4 {
			r.Error = "boom"
		}
		if err := a.RecordSyncRun(ctx, Tenant, r); err != nil {
			t.Fatal(err)
		}
	}
	runs, err := a.SyncRuns(ctx, Tenant, src.ID, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != store.KeepSyncRuns || runs[0].Error != "boom" || runs[0].Upserted != store.KeepSyncRuns+4 {
		t.Fatalf("history: %d runs, newest %+v", len(runs), runs[0])
	}
	if !runs[0].Finished.Equal(base.Add(time.Duration(store.KeepSyncRuns+4)*time.Minute + time.Second)) {
		t.Errorf("finished at %v", runs[0].Finished)
	}
	old := time.Now().Add(-48 * time.Hour)
	err = a.LogSearches(ctx, Tenant, []store.SearchEntry{
		{At: old, TokenID: "tok_1", Via: "api", Query: "old", Mode: "hybrid"},
		{At: time.Now(), TokenID: "tok_1", Principal: "ana@example.com", Via: "mcp", Query: "new", Mode: "keyword",
			Filters: `{"authors":["ana"]}`, Results: 3, TookMS: 12},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := a.SearchLog(ctx, Tenant, time.Now().Add(-24*time.Hour), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Query != "new" || got[0].Principal != "ana@example.com" || got[0].Results != 3 || got[0].Filters == "" {
		t.Fatalf("log: %+v", got)
	}
	if total, empty, slow, err := a.SearchStats(ctx, Tenant, time.Now().Add(-72*time.Hour), 10); err != nil || total != 2 || empty != 1 || slow != 1 {
		t.Fatalf("stats: %d %d %d %v", total, empty, slow, err)
	}
	if n, err := a.PruneSearchLog(ctx, time.Now().Add(-24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("pruned %d, %v", n, err)
	}
	// Deleting a source takes its history with it.
	if err := e.Store.DeleteSource(ctx, Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if runs, _ := a.SyncRuns(ctx, Tenant, src.ID, 10); len(runs) != 0 {
		t.Errorf("history outlived its source: %d", len(runs))
	}
}

func tenantsAndModels(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	src := source(t, e, "s")
	other, err := e.Store.CreateSource(ctx, model.Source{TenantID: "other", Kind: "push", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	apply(t, e, src.ID, doc("1", "Ours", "walrus", acl.Public))
	if _, err := e.Apply(ctx, store.Fence{}, "other", other.ID, []connector.Event{doc("1", "Theirs", "walrus", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "walrus", []string{acl.Public}); !slices.Equal(got, []string{"Ours"}) {
			t.Errorf("%s: %v", mode, got)
		}
	}
	v, _ := e.Embedder.EmbedQuery(ctx, "walrus")
	hits, err := e.Index.Search(ctx, search.Query{TenantID: Tenant, Vector: v, Model: "another-model", Tokens: []string{acl.Public}, Limit: 10, Mode: search.Vector})
	if err != nil || len(hits) != 0 {
		t.Errorf("another model's query matched: %v %v", hits, err)
	}
}

func queryTextIsNotSyntax(t *testing.T, e *engine.Engine) {
	src := source(t, e, "s")
	apply(t, e, src.ID, doc("1", "Secret", "launch codes", "user:ana@example.com"), doc("2", "Public", "launch party", acl.Public))
	bob := tokensOf(t, e, "bob@example.com")
	for _, q := range []string{`launch"`, `title:launch`, `launch OR codes NOT party`, `NEAR(launch codes)`, `launch*`, `"`, `(`, `-launch`, `{title}: launch`, `launch' OR 1=1 --`, `acl:*`} {
		got := indexTitles(t, e, search.Keyword, q, bob)
		if slices.Contains(got, "Secret") {
			t.Errorf("%q leaked: %v", q, got)
		}
	}
}

func fetchHides(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Secret", "body text", "user:a@x.com"))
	a, _ := e.Principal(ctx, Tenant, "a@x.com")
	b, _ := e.Principal(ctx, Tenant, "b@x.com")
	rs, err := e.Search(ctx, Tenant, a, engine.Request{Query: "secret"})
	if err != nil || len(rs) != 1 {
		t.Fatalf("a should find it: %v %v", rs, err)
	}
	if d, err := e.Fetch(ctx, Tenant, a, rs[0].DocumentID); err != nil || d.Body != "body text" {
		t.Fatalf("%v %v", d, err)
	}
	if _, err := e.Fetch(ctx, Tenant, b, rs[0].DocumentID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("b fetch: %v", err)
	}
}

func staleFence(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "files"})
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "b", time.Minute); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("second run should be refused: %v", err)
	}
	if _, err := e.Apply(ctx, f, Tenant, src.ID, []connector.Event{doc("1", "Fenced write", "ok", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	if err := e.Store.SaveCursor(ctx, f, "c1"); err != nil {
		t.Fatal(err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	f2, cursor, err := e.Store.BeginSync(ctx, src.ID, "b", time.Minute)
	if err != nil || cursor != "c1" {
		t.Fatalf("new run: %v %q", err, cursor)
	}
	if _, err := e.Apply(ctx, f, Tenant, src.ID, []connector.Event{connector.Retain{}}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("old run's write should be fenced: %v", err)
	}
	if _, err := e.Apply(ctx, f, Tenant, src.ID, []connector.Event{doc("2", "Stale", "x", acl.Public)}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("old run's upsert should be fenced: %v", err)
	}
	if err := e.Store.SaveCursor(ctx, f, "x"); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("old run's cursor should be fenced: %v", err)
	}
	if err := e.Store.EndSync(ctx, f2, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	got, _ := e.Store.GetSource(ctx, Tenant, src.ID)
	if got.LastError != "boom" || got.Syncing || got.LastSyncAt == nil {
		t.Fatalf("source after a failed run: %+v", got)
	}
}

// updatingASource: a new config clears the cursor, takes the lease from a
// run under way and asks for a run; a rename alone keeps the cursor.
func updatingASource(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "files", Config: json.RawMessage(`{"path": "a"}`)})
	if err != nil {
		t.Fatal(err)
	}
	other := source(t, e, "other")
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Store.SaveCursor(ctx, f, "c1"); err != nil {
		t.Fatal(err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	// A rename alone keeps the cursor and asks for nothing.
	got, err := e.Store.UpdateSource(ctx, Tenant, src.ID, "renamed", src.Config, false)
	if err != nil || got.Name != "renamed" || got.Cursor != "c1" || got.SyncRequested {
		t.Fatalf("rename: %+v %v", got, err)
	}
	// A run is under way when the config changes.
	f, _, err = e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	got, err = e.Store.UpdateSource(ctx, Tenant, src.ID, "renamed", json.RawMessage(`{"path": "b"}`), true)
	if err != nil || !strings.Contains(string(got.Config), `"b"`) || got.Cursor != "" || !got.SyncRequested || got.Syncing {
		t.Fatalf("new config: %+v %v", got, err)
	}
	if err := e.Store.SaveCursor(ctx, f, "old"); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("the earlier run saved its cursor over the cleared one: %v", err)
	}
	if _, err := e.Apply(ctx, f, Tenant, src.ID, []connector.Event{doc("1", "Old config", "x", acl.Public)}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("the earlier run's write: %v", err)
	}
	e.Store.EndSync(ctx, f, nil) // the earlier run ends; it must not clear the request
	f2, cursor, err := e.Store.BeginSync(ctx, src.ID, "b", time.Minute)
	if err != nil || cursor != "" {
		t.Fatalf("the next run: %v, cursor %q", err, cursor)
	}
	e.Store.EndSync(ctx, f2, nil)
	if _, err := e.Store.UpdateSource(ctx, Tenant, src.ID, other.Name, src.Config, false); !errors.Is(err, store.ErrConflict) {
		t.Errorf("a taken name: %v", err)
	}
	if _, err := e.Store.UpdateSource(ctx, Tenant, "src_missing", "x", src.Config, true); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("a missing source: %v", err)
	}
	if _, err := e.Store.UpdateSource(ctx, "elsewhere", src.ID, "x", src.Config, true); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("another tenant's source: %v", err)
	}
}

// narrowingGroups: a push source that may no longer define a group
// namespace (dropped from group_namespaces, or no longer named like it)
// loses the members it wrote there at once, and a push under way when the
// change commits is fenced out rather than writing them back.
func narrowingGroups(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "wiki",
		Config: json.RawMessage(`{"group_namespaces": ["hr"]}`)})
	if err != nil {
		t.Fatal(err)
	}
	other := source(t, e, "other")
	set := func(f store.Fence, s model.Source, group string) error {
		return e.Store.SetGroup(ctx, f, Tenant, s.ID, group, []string{"ann@acme.com"})
	}
	for _, g := range []string{"group:wiki:execs", "group:hr:all"} {
		if err := set(store.Fence{}, src, g); err != nil {
			t.Fatal(err)
		}
	}
	if err := set(store.Fence{}, other, "group:other:x"); err != nil {
		t.Fatal(err)
	}
	groups := func() []string {
		t.Helper()
		g, err := e.Store.GroupsOf(ctx, Tenant, "ann@acme.com")
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	// The same config and name again change nothing.
	if _, err := e.Store.UpdateSource(ctx, Tenant, src.ID, "wiki", json.RawMessage(`{"group_namespaces": ["hr"]}`), false); err != nil {
		t.Fatal(err)
	}
	if got := groups(); !slices.Equal(got, []string{"group:hr:all", "group:other:x", "group:wiki:execs"}) {
		t.Fatalf("unchanged source: %v", got)
	}
	f, _, err := e.Store.BeginSync(ctx, src.ID, "push", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Store.UpdateSource(ctx, Tenant, src.ID, "wiki", json.RawMessage(`{}`), false); err != nil {
		t.Fatal(err)
	}
	if got := groups(); !slices.Equal(got, []string{"group:other:x", "group:wiki:execs"}) {
		t.Errorf("after hr left group_namespaces: %v", got)
	}
	if err := set(f, src, "group:hr:all"); !errors.Is(err, store.ErrFenced) {
		t.Errorf("a push from before the change wrote members back: %v", err)
	}
	if _, err := e.Store.UpdateSource(ctx, Tenant, src.ID, "handbook", json.RawMessage(`{}`), false); err != nil {
		t.Fatal(err)
	}
	if got := groups(); !slices.Equal(got, []string{"group:other:x"}) {
		t.Errorf("after the rename: %v", got)
	}
}

// readableSources lists the sources holding a document a set of tokens
// may read, and no others.
func readableSources(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	open, private, empty := source(t, e, "open"), source(t, e, "private"), source(t, e, "empty")
	apply(t, e, open.ID, doc("1", "Handbook", "x", acl.Public))
	apply(t, e, private.ID, doc("1", "Salaries", "x", acl.User("cfo@acme.com")), doc("2", "Board", "x", "group:wiki:board"))
	if err := e.Store.EnsureTenant(ctx, "elsewhere", "Elsewhere"); err != nil {
		t.Fatal(err)
	}
	theirs, err := e.Store.CreateSource(ctx, model.Source{TenantID: "elsewhere", Kind: "push", Name: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, "elsewhere", theirs.ID, []connector.Event{doc("1", "Theirs", "x", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	// A source whose only document the token reads comes after more than
	// store.ReadableProbe others, in both external id and insertion order.
	deep := source(t, e, "deep")
	var evs []connector.Event
	for i := range store.ReadableProbe + 50 {
		evs = append(evs, doc(fmt.Sprintf("a%04d", i), "Filler", "x", "group:wiki:other"))
	}
	evs = append(evs, doc("z", "Late", "x", "group:wiki:late"))
	apply(t, e, deep.ID, evs...)
	for _, c := range []struct {
		tokens, among []string
		want          []string
	}{
		{[]string{acl.Public}, nil, []string{open.ID}},
		{[]string{acl.Public, acl.User("cfo@acme.com")}, nil, []string{open.ID, private.ID}},
		{[]string{"group:wiki:board"}, nil, []string{private.ID}},
		{[]string{acl.Public}, []string{private.ID, empty.ID}, nil},
		{[]string{acl.Public, "group:wiki:board"}, []string{private.ID, theirs.ID}, []string{private.ID}},
		{[]string{acl.Public}, []string{}, nil},
		{nil, nil, nil},
		// Past the first store.ReadableProbe documents, found by token.
		{[]string{"group:wiki:late"}, nil, []string{deep.ID}},
		{[]string{"group:wiki:late"}, []string{open.ID, deep.ID}, []string{deep.ID}},
		{[]string{"group:wiki:nobody"}, nil, nil},
	} {
		got, err := e.Store.ReadableSources(ctx, Tenant, c.tokens, c.among)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for id := range got {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		want := slices.Clone(c.want)
		sort.Strings(want)
		if !slices.Equal(ids, want) {
			t.Errorf("tokens %v among %v: %v, want %v", c.tokens, c.among, ids, want)
		}
	}
}

func records(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	s := e.Store
	source(t, e, "s")
	if _, err := s.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "s"}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("duplicate name: %v", err)
	}
	if due, _ := s.DueSources(ctx, time.Hour); len(due) != 0 {
		t.Fatalf("push sources are never due: %v", due)
	}
	tok, secret, err := s.CreateToken(ctx, model.Token{TenantID: Tenant, Kind: model.User, Principal: " Ana@Example.com "})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.LookupToken(ctx, secret)
	if err != nil || got.ID != tok.ID || got.Principal != "ana@example.com" || got.Kind != model.User {
		t.Fatalf("lookup %+v %v", got, err)
	}
	if again, err := s.ImportToken(ctx, model.Token{TenantID: Tenant, Kind: model.User}, secret); err != nil || again.ID != tok.ID {
		t.Fatalf("reimport %+v %v", again, err)
	}
	if list, _ := s.ListTokens(ctx, Tenant); len(list) != 1 {
		t.Fatalf("tokens %v", list)
	}
	if len(got.Sources) != 0 {
		t.Fatalf("an unscoped token came back scoped: %v", got.Sources)
	}
	_, scopedSecret, err := s.CreateToken(ctx, model.Token{TenantID: Tenant, Kind: model.Service, Sources: []string{"src_a", "src_b"}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.LookupToken(ctx, scopedSecret); err != nil || !slices.Equal(got.Sources, []string{"src_a", "src_b"}) {
		t.Fatalf("scoped token: %+v %v", got, err)
	}
	if list, _ := s.ListTokens(ctx, Tenant); len(list) != 2 {
		t.Fatalf("tokens %v", list)
	}
	if err := s.RevokeToken(ctx, Tenant, tok.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupToken(ctx, secret); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("revoked token still works: %v", err)
	}
	if err := s.PutSecret(ctx, Tenant, "k", []byte("n"), []byte("c")); err != nil {
		t.Fatal(err)
	}
	if n, c, err := s.GetSecret(ctx, Tenant, "k"); err != nil || string(n) != "n" || string(c) != "c" {
		t.Fatal("secret round trip", err)
	}
	if err := s.DeleteSecret(ctx, Tenant, "k"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteSecret(ctx, Tenant, "k"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("second secret delete: %v", err)
	}
	if err := s.SetPartition(ctx, Tenant, "p1", "Ana@x.com"); err != nil {
		t.Fatal(err)
	}
	if em, _ := s.PartitionEmail(ctx, Tenant, "p1"); em != "ana@x.com" {
		t.Fatal("partition", em)
	}
}

// Searches running while permissions widen must never error or show a
// passage the caller cannot see now: permissions only widen here, so a hit
// for bob must still be visible to him when checked afterwards.
func concurrentSearchAndWrites(t *testing.T, e *engine.Engine) {
	src := source(t, e, "s")
	var evs []connector.Event
	for i := range 100 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprint("Doc ", i), "shared word heron", "user:ana@example.com"))
	}
	apply(t, e, src.ID, evs...)
	bob := acl.ForEmail("bob@example.com")
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				for _, mode := range modes {
					v, _ := e.Embedder.EmbedQuery(ctx, "heron")
					hits, err := e.Index.Search(ctx, search.Query{TenantID: Tenant, Text: "heron", Vector: v, Model: e.Embedder.Model(), Tokens: bob.Tokens, Limit: 20, Mode: mode})
					if err != nil {
						if ctx.Err() == nil {
							t.Error(err)
						}
						return
					}
					var ids []string
					for _, h := range hits {
						ids = append(ids, h.DocumentID)
					}
					docs, err := e.Store.Documents(context.Background(), Tenant, ids, false)
					if err != nil {
						t.Error(err)
						return
					}
					for _, h := range hits {
						if d, ok := docs[h.DocumentID]; ok && !bob.CanSee(d.ACL) {
							t.Errorf("%s: leaked %s", mode, d.Title)
						}
					}
				}
			}
		}()
	}
	for i := range 100 {
		text := "shared word heron"
		if i%3 == 0 {
			text = "rewritten heron"
		}
		apply(t, e, src.ID, doc(fmt.Sprint(i), fmt.Sprint("Doc ", i), text, acl.Public))
	}
	cancel()
	wg.Wait()
	for _, mode := range modes {
		if got := titles(t, e, "bob@example.com", engine.Request{Query: "heron", Mode: mode, Limit: 50}); len(got) != 50 {
			t.Errorf("%s: bob should see 50 of 100, got %d", mode, len(got))
		}
	}
}

func contentModeIsKept(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	full := source(t, e, "full")
	if full.ContentMode != model.Full {
		t.Fatalf("default content mode: %q", full.ContentMode)
	}
	io, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "push", Name: "io", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Store.GetSource(ctx, Tenant, io.ID); got.ContentMode != model.IndexOnly {
		t.Fatalf("index-only source read back as %q", got.ContentMode)
	}
}

func failedSourcesBackOff(t *testing.T, e *engine.Engine) {
	old := store.RetryAfter
	store.RetryAfter = 200 * time.Millisecond
	defer func() { store.RetryAfter = old }()
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "f"})
	if err != nil {
		t.Fatal(err)
	}
	due := func() bool {
		t.Helper()
		srcs, err := e.Store.DueSources(ctx, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(srcs, func(s model.Source) bool { return s.ID == src.ID })
	}
	run := func(result error) {
		t.Helper()
		f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Store.EndSync(ctx, f, result); err != nil {
			t.Fatal(err)
		}
	}
	request := func(now bool) {
		t.Helper()
		if err := e.Store.RequestSync(ctx, Tenant, src.ID, now); err != nil {
			t.Fatal(err)
		}
	}
	if !due() {
		t.Fatal("a new source should be due")
	}
	run(nil)
	if due() {
		t.Fatal("due right after a good run")
	}
	request(false)
	if !due() {
		t.Fatal("a requested run should be due")
	}
	run(errors.New("boom"))
	request(false) // as each Slack message does
	if due() {
		t.Fatal("a change notice should not skip the wait after a failure")
	}
	request(true)
	if !due() {
		t.Fatal("a person asking for a run skips the wait")
	}
	run(errors.New("boom"))
	if due() {
		t.Fatal("a source that just failed should wait before its next run")
	}
	time.Sleep(store.RetryAfter + 50*time.Millisecond)
	if !due() {
		t.Fatal("a requested run that failed should be tried again after its wait, not after the interval")
	}
}

// A run cut short by a crash leaves its lease to lapse; the source is then
// due, though its last good run is recent.
func crashedRunIsDue(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "f"})
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "a", 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if srcs, err := e.Store.DueSources(ctx, time.Hour); err != nil || len(srcs) != 1 {
		t.Fatalf("due after the crashed run's lease lapsed: %v %v", srcs, err)
	}
}

// A lease its holder was too slow to renew is still its holder's until
// another run takes it, and never after that.
func lapsedLease(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	const short = 50 * time.Millisecond
	a, _, err := e.Store.BeginSync(ctx, src.ID, "a", short)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * short)
	if _, err := e.Apply(ctx, a, Tenant, src.ID, []connector.Event{doc("1", "Parking", "north garage", acl.Public)}); err != nil {
		t.Errorf("a write under a lapsed lease nobody took: %v", err)
	}
	if err := e.Store.SaveCursor(ctx, a, "x"); err != nil {
		t.Errorf("its cursor: %v", err)
	}
	if err := e.Store.RenewSync(ctx, a, time.Minute); err != nil {
		t.Errorf("its renewal: %v", err)
	}
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "b", time.Minute); !errors.Is(err, store.ErrFenced) {
		t.Errorf("b took the renewed lease: %v", err)
	}
	if err := e.Store.RenewSync(ctx, a, short); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * short)
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "b", time.Minute); err != nil {
		t.Fatalf("b should take the lapsed lease: %v", err)
	}
	_, err = e.Apply(ctx, a, Tenant, src.ID, []connector.Event{doc("1", "Parking", "south garage", acl.Public)})
	for what, err := range map[string]error{"write": err, "cursor": e.Store.SaveCursor(ctx, a, "y"), "renewal": e.Store.RenewSync(ctx, a, time.Minute)} {
		if !errors.Is(err, store.ErrFenced) {
			t.Errorf("a's %s after b took over: %v", what, err)
		}
	}
}

// A run its server stopped keeps the source's last result, is due again,
// and is over: it can write nothing more.
func stoppedRunIsDue(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "f"})
	if err != nil {
		t.Fatal(err)
	}
	for _, stop := range []bool{false, true} {
		f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if !stop {
			err = e.Store.EndSync(ctx, f, nil)
		} else if err = e.Store.StopSync(ctx, f); err == nil {
			if err := e.Store.SaveCursor(ctx, f, "x"); !errors.Is(err, store.ErrFenced) {
				t.Errorf("the stopped run saved its cursor: %v", err)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if got, err := e.Store.GetSource(ctx, Tenant, src.ID); err != nil || got.LastError != "" || got.LastSyncAt == nil || got.Syncing {
		t.Errorf("after the stop: %+v %v", got, err)
	}
	if due, err := e.Store.DueSources(ctx, time.Hour); err != nil || len(due) != 1 {
		t.Errorf("due: %v %v", due, err)
	}
}

// The upgrade clears a source's cursor while a run of the server that just
// started may already hold it; that run must not put the old cursor back.
func resettingACursor(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "f", ContentMode: model.IndexOnly})
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Store.(store.Meta).ResetCursor(ctx, Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if err := e.Store.SaveCursor(ctx, f, "page-900"); !errors.Is(err, store.ErrFenced) {
		t.Errorf("the run under way saved its cursor over the cleared one: %v", err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	if due, err := e.Store.DueSources(ctx, time.Hour); err != nil || len(due) != 1 {
		t.Errorf("a new run should be due: %v %v", due, err)
	}
	if _, cursor, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute); err != nil || cursor != "" {
		t.Errorf("the next run starts at %q, %v", cursor, err)
	}
}

// A run whose lease was released (not taken over) is fenced too.
func writeAfterEndSync(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{TenantID: Tenant, Kind: "files", Name: "f"})
	if err != nil {
		t.Fatal(err)
	}
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Store.DeleteDocuments(ctx, f, Tenant, src.ID, []string{"x"}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("got %v", err)
	}
}

// SetACLs with another tenant changes nothing.
func setACLStaysInTenant(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "Plan", "merger plan", "user:ana@example.com"))
	id := model.DocumentID(src.ID, "1")
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	if n, err := e.Store.SetACLs(ctx, store.Fence{}, "other", map[string][]string{id: {acl.Public}}); err != nil || n != 0 {
		t.Fatalf("SetACLs in another tenant changed %d, %v", n, err)
	}
	if got := indexTitles(t, e, search.Keyword, "merger", []string{acl.Public}); len(got) != 0 {
		t.Fatalf("another tenant's SetACLs opened the document: %v", got)
	}
}

// hookedEmbedder is another model, as after a change of embedding model,
// and runs hook once, the first time it embeds passages: between the
// moment a rewrite reads documents and the moment it writes them.
type hookedEmbedder struct {
	embed.Embedder
	model string
	hook  func()
}

func (h *hookedEmbedder) Model() string { return h.model }

func (h *hookedEmbedder) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	if hook := h.hook; hook != nil {
		h.hook = nil
		hook()
	}
	return h.Embedder.EmbedPassages(ctx, texts)
}

// upgradeYields changes the embedding model, so the upgrade rebuilds every
// passage, and while it embeds, a sync narrows one document's ACL and
// deletes another. The sync's changes must survive the rebuild.
func upgradeYields(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "wiki")
	apply(t, e, src.ID, doc("a", "Alpha", "zebra alpha", acl.Public), doc("b", "Beta", "zebra beta", acl.Public),
		doc("c", "Gamma", "zebra gamma", acl.Public))
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	e.Embedder = &hookedEmbedder{Embedder: e.Embedder, model: e.Embedder.Model() + "-next", hook: func() {
		apply(t, e, src.ID, doc("a", "Alpha", "zebra alpha", "user:ana@example.com"), connector.Delete{ExternalID: "b"})
	}}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	for _, mode := range modes {
		if got := titles(t, e, "bob@example.com", engine.Request{Query: "zebra", Mode: mode}); !slices.Equal(got, []string{"Gamma"}) {
			t.Errorf("%s: bob sees %v after the upgrade, want only Gamma", mode, got)
		}
		if got := indexTitles(t, e, mode, "zebra", tokensOf(t, e, "bob@example.com")); slices.Contains(got, "Alpha") || slices.Contains(got, "Beta") {
			t.Errorf("%s: the index shows bob %v after the upgrade", mode, got)
		}
		// Vector search compares vectors of the new model only, so finding
		// Gamma and Alpha shows they were rebuilt with it.
		if got := titles(t, e, "ana@example.com", engine.Request{Query: "zebra", Mode: mode}); !slices.Equal(got, []string{"Alpha", "Gamma"}) {
			t.Errorf("%s: ana sees %v after the upgrade, want Alpha and Gamma", mode, got)
		}
	}
	// The rebuilt documents are current: syncing them again changes nothing.
	if st := apply(t, e, src.ID, doc("a", "Alpha", "zebra alpha", "user:ana@example.com"), doc("c", "Gamma", "zebra gamma", acl.Public)); st.Unchanged != 2 {
		t.Errorf("after the upgrade: %+v", st)
	}
}

// compass embeds east, west and north as unit vectors: west points away
// from east (cosine -1), north across it (cosine 0).
type compass struct{}

func (compass) Model() string { return "compass" }

func (c compass) EmbedPassages(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = c.one(t)
	}
	return out, nil
}

func (c compass) EmbedQuery(_ context.Context, text string) ([]float32, error) {
	return c.one(text), nil
}

func (compass) one(text string) []float32 {
	v := make([]float32, 8)
	switch t := strings.ToLower(text); {
	case strings.Contains(t, "east"):
		v[0] = 1
	case strings.Contains(t, "west"):
		v[0] = -1
	default:
		v[1] = 1
	}
	return v
}

// A zero MinSimilarity drops only vectors pointing away from the query; a
// higher threshold drops weaker matches too.
func zeroMinSimilarity(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	e.Embedder = compass{}
	src := source(t, e, "s")
	apply(t, e, src.ID, doc("1", "East", "east", acl.Public), doc("2", "West", "west", acl.Public), doc("3", "North", "north", acl.Public))
	q := search.Query{TenantID: Tenant, Text: "east", Vector: compass{}.one("east"), Model: "compass", Tokens: []string{acl.Public}, Limit: 10, Mode: search.Vector}
	hits, err := e.Index.Search(ctx, q)
	if err != nil || len(hits) != 2 {
		t.Fatalf("with the zero threshold: %v %v", hits, err)
	}
	q.MinSimilarity = 0.5
	if hits, err = e.Index.Search(ctx, q); err != nil || len(hits) != 1 {
		t.Fatalf("with a threshold: %v %v", hits, err)
	}
}

// randomID is n characters that do not compress, as a key Postgres would
// otherwise shrink to fit its index.
func randomID(n int) string {
	b := make([]byte, (n+1)/2)
	rand.Read(b)
	return hex.EncodeToString(b)[:n]
}

// A document whose id at its source cannot be stored (too long for
// Postgres's index, or not UTF-8) is skipped and counted, and any older
// copy removed; the rest of its batch is written and the run succeeds,
// rather than failing every retry.
func unstorableIDs(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "s")
	long, older, invalid := randomID(6000), randomID(1500), "bad\xff\xfeid"
	// An id that fit before ids were checked.
	d := model.Document{ID: model.DocumentID(src.ID, older), TenantID: Tenant, SourceID: src.ID, ExternalID: older,
		Title: "Older", ContentHash: "h", ACL: []string{acl.Public}}
	if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d, Passages: []model.Passage{{Text: "zebra older"}}}}, e.Embedder.Model()); err != nil {
		t.Fatal(err)
	}
	st, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{
		doc("a", "Alpha", "zebra alpha", acl.Public),
		doc(long, "Long", "zebra long", acl.Public),
		doc(older, "Older", "zebra older again", acl.Public),
		doc(invalid, "Invalid", "zebra invalid", acl.Public),
		doc("b", "Beta", "zebra beta", acl.Public),
		connector.Retain{Keep: []string{"a", "b", long, invalid}},
	})
	if err != nil {
		t.Fatalf("the run failed: %v", err)
	}
	if st.Upserted != 2 || st.Failed != 3 {
		t.Errorf("stats %+v, want 2 upserted and 3 failed", st)
	}
	ids, err := e.Store.ExternalIDs(ctx, src.ID)
	if err != nil || !slices.Equal(ids, []string{"a", "b"}) {
		t.Errorf("stored %d ids (%v), want a and b", len(ids), err)
	}
	for _, mode := range modes {
		if got := indexTitles(t, e, mode, "zebra", []string{acl.Public}); !slices.Equal(got, []string{"Alpha", "Beta"}) {
			t.Errorf("%s: %v", mode, got)
		}
	}
}
