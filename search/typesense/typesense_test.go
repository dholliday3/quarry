package typesense

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
	"github.com/typesense/typesense-go/v3/typesense/api"
)

// newIndex opens a fresh collection on the test Typesense, dropped when the
// test ends. Set QUARRY_TEST_TYPESENSE_URL and QUARRY_TEST_TYPESENSE_KEY to
// run these tests; without them they skip, except in CI, where they fail.
func newIndex(t testing.TB, cfg Config) *Index {
	t.Helper()
	url, key := os.Getenv("QUARRY_TEST_TYPESENSE_URL"), os.Getenv("QUARRY_TEST_TYPESENSE_KEY")
	if url == "" || key == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("QUARRY_TEST_TYPESENSE_URL and QUARRY_TEST_TYPESENSE_KEY must be set in CI")
		}
		t.Skip("set QUARRY_TEST_TYPESENSE_URL and QUARRY_TEST_TYPESENSE_KEY to run Typesense tests")
	}
	b := make([]byte, 6)
	rand.Read(b)
	cfg.URL, cfg.APIKey = url, key
	cfg.Collection = "quarry_test_" + hex.EncodeToString(b)
	ix, err := Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ix.Drop(context.Background()); err != nil {
			t.Errorf("drop %s: %v", ix.Collection(), err)
		}
	})
	return ix
}

// newEngine builds an engine like testenv.Engine, but searching Typesense
// and recording changes in the outbox.
func newEngine(t testing.TB, ix *Index) *engine.Engine {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, testdb.URL(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	st.Outbox = true
	if err := st.EnsureTenant(ctx, testenv.Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	return &engine.Engine{Store: st, Index: ix, Embedder: embed.Hash{Dims: 64}, Log: testenv.Logger()}
}

func setup(t *testing.T, cfg ...Config) (*engine.Engine, *Index, model.Source) {
	t.Helper()
	ix := newIndex(t, append(cfg, Config{})[0])
	e := newEngine(t, ix)
	return e, ix, testenv.Source(t, e, "push", "docs")
}

func doc(id, title, text string, acl ...string) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: title, Text: text, ACL: acl}}
}

func apply(t *testing.T, e *engine.Engine, src string, evs ...connector.Event) {
	t.Helper()
	ctx := context.Background()
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src, evs); err != nil {
		t.Fatal(err)
	}
}

func drain(t *testing.T, e *engine.Engine, ix *Index) {
	t.Helper()
	if err := e.SyncMirror(context.Background(), ix); err != nil {
		t.Fatal(err)
	}
}

func titles(rs []engine.Result) []string {
	out := []string{}
	for _, r := range rs {
		out = append(out, r.Title)
	}
	return out
}

func sameSet(a, b []string) bool {
	a, b = append([]string(nil), a...), append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	return strings.Join(a, "\x00") == strings.Join(b, "\x00")
}

var modes = []search.Mode{search.Hybrid, search.Keyword, search.Vector}

// query searches the index directly, without the engine's Postgres check,
// to show what the index alone would let through.
func query(t *testing.T, e *engine.Engine, ix *Index, text string, mode search.Mode, tokens []string, sources ...string) []search.Hit {
	t.Helper()
	ctx := context.Background()
	q := search.Query{TenantID: testenv.Tenant, Text: text, Tokens: tokens, SourceIDs: sources, Limit: 50, Mode: mode, Model: e.Embedder.Model()}
	if mode != search.Keyword {
		v, err := e.Embedder.EmbedQuery(ctx, text)
		if err != nil {
			t.Fatal(err)
		}
		q.Vector = v
	}
	hits, err := ix.Search(ctx, q)
	if err != nil {
		t.Fatalf("%s search %q: %v", mode, text, err)
	}
	return hits
}

func docsOf(hits []search.Hit) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, h := range hits {
		if !seen[h.DocumentID] {
			seen[h.DocumentID] = true
			out = append(out, h.DocumentID)
		}
	}
	return out
}

func TestSearchRespectsPermissionsInEveryMode(t *testing.T) {
	for _, h := range []HybridStrategy{HybridNative, HybridFuse} {
		t.Run(string(h), func(t *testing.T) { testPermissions(t, h) })
	}
}

func testPermissions(t *testing.T, hybrid HybridStrategy) {
	e, ix, src := setup(t, Config{Hybrid: hybrid})
	ctx := context.Background()
	apply(t, e, src.ID,
		doc("1", "Travel policy", "Book economy flights for travel under six hours.", acl.Public),
		doc("2", "Salary bands", "Engineering salary bands for travel staff.", "group:docs:hr"),
		doc("3", "Ana's notes", "Flights to Lisbon for the offsite travel.", "user:ana@example.com"),
		connector.Group{Group: "group:docs:hr", Members: []string{"Hana@Example.com"}},
	)
	drain(t, e, ix)
	ids := map[string]string{
		"Travel policy": model.DocumentID(src.ID, "1"),
		"Salary bands":  model.DocumentID(src.ID, "2"),
		"Ana's notes":   model.DocumentID(src.ID, "3"),
	}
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
			p, err := e.Principal(ctx, testenv.Tenant, c.who)
			if err != nil {
				t.Fatal(err)
			}
			rs, err := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "travel", Mode: mode})
			if err != nil {
				t.Fatal(err)
			}
			if got := titles(rs); !sameSet(got, c.want) {
				t.Errorf("engine, %s as %q: got %v, want %v", mode, c.who, got, c.want)
			}
			// The index itself must filter too: the engine's check against
			// Postgres is a second line, not the only one.
			var want []string
			for _, w := range c.want {
				want = append(want, ids[w])
			}
			if got := docsOf(query(t, e, ix, "travel", mode, p.Tokens)); !sameSet(got, want) {
				t.Errorf("index, %s as %q: got %v, want %v", mode, c.who, got, want)
			}
		}
	}
}

func TestDeletesAndACLChangesReachTypesense(t *testing.T) {
	e, ix, src := setup(t)
	apply(t, e, src.ID,
		doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com"),
		doc("2", "Launch plan", "The search launch is in March.", acl.Public),
	)
	drain(t, e, ix)
	a, b := []string{acl.Public, "user:a@x.com"}, []string{acl.Public, "user:b@x.com"}
	roadmap, launch := model.DocumentID(src.ID, "1"), model.DocumentID(src.ID, "2")
	for _, mode := range modes {
		if got := docsOf(query(t, e, ix, "roadmap search", mode, a)); !sameSet(got, []string{roadmap, launch}) {
			t.Fatalf("%s: a should see both: %v", mode, got)
		}
		if got := docsOf(query(t, e, ix, "roadmap search", mode, b)); !sameSet(got, []string{launch}) {
			t.Fatalf("%s: b should see only the launch plan: %v", mode, got)
		}
	}

	// Sharing with b, then narrowing the launch plan to a.
	apply(t, e, src.ID,
		doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com", "user:b@x.com"),
		doc("2", "Launch plan", "The search launch is in March.", "user:a@x.com"),
	)
	drain(t, e, ix)
	for _, mode := range modes {
		if got := docsOf(query(t, e, ix, "roadmap search", mode, b)); !sameSet(got, []string{roadmap}) {
			t.Errorf("%s: after the ACL change b should see only the roadmap: %v", mode, got)
		}
	}

	// A content change replaces the passages: the old text is gone.
	apply(t, e, src.ID, doc("1", "Roadmap", "Next quarter we ship billing.", "user:a@x.com", "user:b@x.com"))
	drain(t, e, ix)
	if got := docsOf(query(t, e, ix, "search", search.Keyword, a)); !sameSet(got, []string{launch}) {
		t.Errorf("old roadmap text still found: %v", got)
	}
	if got := docsOf(query(t, e, ix, "billing", search.Keyword, a)); !sameSet(got, []string{roadmap}) {
		t.Errorf("new roadmap text not found: %v", got)
	}

	// Deleting removes every passage.
	apply(t, e, src.ID, connector.Delete{ExternalID: "1"})
	drain(t, e, ix)
	for _, mode := range modes {
		for _, d := range docsOf(query(t, e, ix, "roadmap billing", mode, a)) {
			if d == roadmap {
				t.Errorf("%s: deleted roadmap still in the index", mode)
			}
		}
	}
	// Deleting the source removes its documents too.
	if err := e.Store.DeleteSource(context.Background(), testenv.Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	drain(t, e, ix)
	for _, mode := range modes {
		if got := query(t, e, ix, "launch", mode, a); len(got) != 0 {
			t.Errorf("%s: deleted source still in the index: %v", mode, got)
		}
	}
}

func TestStaleCopyCannotLeak(t *testing.T) {
	e, ix, src := setup(t)
	ctx := context.Background()
	apply(t, e, src.ID, doc("1", "Reorg", "The reorganisation plan for the platform team.", acl.Public))
	drain(t, e, ix)
	// Narrowed in Postgres, not yet copied to Typesense.
	apply(t, e, src.ID, doc("1", "Reorg", "The reorganisation plan for the platform team.", "user:ceo@x.com"))
	if n, _ := e.Store.(*store.Store).OutboxLen(ctx); n == 0 {
		t.Fatal("expected the ACL change to wait in the outbox")
	}
	bob, _ := e.Principal(ctx, testenv.Tenant, "bob@x.com")
	ceo, _ := e.Principal(ctx, testenv.Tenant, "ceo@x.com")
	for _, mode := range modes {
		if got := query(t, e, ix, "reorganisation plan", mode, bob.Tokens); len(got) == 0 {
			t.Fatalf("%s: the stale copy should still match bob in the index, or this test proves nothing", mode)
		}
		rs, err := e.Search(ctx, testenv.Tenant, bob, engine.Request{Query: "reorganisation plan", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 0 {
			t.Errorf("%s: stale index leaked %v to bob", mode, titles(rs))
		}
		rs, err = e.Search(ctx, testenv.Tenant, ceo, engine.Request{Query: "reorganisation plan", Mode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if got := titles(rs); !sameSet(got, []string{"Reorg"}) {
			t.Errorf("%s: the ceo should still find it: %v", mode, got)
		}
	}
	// A deleted document still in the index is dropped too.
	apply(t, e, src.ID, connector.Delete{ExternalID: "1"})
	rs, err := e.Search(ctx, testenv.Tenant, ceo, engine.Request{Query: "reorganisation plan"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 0 {
		t.Errorf("deleted document returned from a stale index: %v", titles(rs))
	}
}

func TestResetAndRebuildRestoreResults(t *testing.T) {
	e, ix, src := setup(t)
	ctx := context.Background()
	var evs []connector.Event
	topics := []string{"travel", "salary", "laptop", "security", "onboarding", "benefits", "parking", "expenses"}
	for i := 0; i < 60; i++ {
		a, b := topics[i%len(topics)], topics[(i*3+1)%len(topics)]
		tok := []string{acl.Public, "user:a@x.com", "group:eng:all"}[i%3]
		evs = append(evs, doc(fmt.Sprintf("d%02d", i), fmt.Sprintf("%s note %d", a, i),
			fmt.Sprintf("Notes about %s and %s, item %d. %s", a, b, i, strings.Repeat("More about "+b+". ", i%4)), tok))
	}
	apply(t, e, src.ID, evs...)
	drain(t, e, ix)
	type run struct {
		mode   search.Mode
		text   string
		tokens []string
	}
	var runs []run
	for _, m := range modes {
		for _, text := range []string{"travel", "laptop security", "salary benefits parking", "notes item"} {
			for _, toks := range [][]string{{acl.Public}, {acl.Public, "user:a@x.com"}, {acl.Public, "user:a@x.com", "group:eng:all"}} {
				runs = append(runs, run{m, text, toks})
			}
		}
	}
	snapshot := func() []string {
		var out []string
		for _, r := range runs {
			var ids []string
			for _, h := range query(t, e, ix, r.text, r.mode, r.tokens) {
				ids = append(ids, fmt.Sprintf("%d:%.6g", h.PassageID, h.Score))
			}
			out = append(out, strings.Join(ids, ","))
		}
		return out
	}
	before := snapshot()
	nonEmpty := 0
	for _, s := range before {
		if s != "" {
			nonEmpty++
		}
	}
	if nonEmpty < len(before)/2 {
		t.Fatalf("too few searches found anything (%d of %d) for the comparison to mean much", nonEmpty, len(before))
	}
	if err := ix.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	for _, m := range modes {
		if got := query(t, e, ix, "travel", m, []string{acl.Public}); len(got) != 0 {
			t.Fatalf("%s: index not empty after reset: %v", m, got)
		}
	}
	if err := e.Store.(*store.Store).EnqueueAll(ctx); err != nil {
		t.Fatal(err)
	}
	drain(t, e, ix)
	after := snapshot()
	for i := range runs {
		if before[i] != after[i] {
			t.Errorf("%s %q %v differs after rebuild:\nbefore %s\nafter  %s", runs[i].mode, runs[i].text, runs[i].tokens, before[i], after[i])
		}
	}
}

// hostile are ACL tokens (and ids) built to break out of a filter
// expression, or to collide with each other once Typesense normalises them.
var hostile = []string{
	"group:x`] || acl_keys:!=[`",
	"group:a,b",
	"group:[c]",
	"group:d && e",
	"group:f || g",
	"group:g:h:i",
	"group:back\\slash`",
	"group:hr",
	"group:HR",
	"group-hr",
	"grouphr",
	"group:é",
	"group:e",
	"group:" + strings.Repeat("p", 120) + "1",
	"group:" + strings.Repeat("p", 120) + "2",
	"*",
	"`",
	"",
}

func TestHostileValuesNeitherErrorNorWiden(t *testing.T) {
	for _, h := range []HybridStrategy{HybridNative, HybridFuse} {
		t.Run(string(h), func(t *testing.T) { testHostile(t, h) })
	}
}

func testHostile(t *testing.T, hybrid HybridStrategy) {
	ix := newIndex(t, Config{Hybrid: hybrid})
	e := newEngine(t, ix)
	ctx := context.Background()
	src, err := e.Store.CreateSource(ctx, model.Source{ID: "src`] || source_key:!=[`x", TenantID: testenv.Tenant, Kind: "push", Name: "hostile"})
	if err != nil {
		t.Fatal(err)
	}
	var evs []connector.Event
	want := map[string]string{} // token -> the one document it may see
	for i, tok := range hostile {
		if tok == "" {
			continue
		}
		id := fmt.Sprintf("h%02d", i)
		evs = append(evs, doc(id, "Hostile "+id, "Shared quarterly figures for the hostile test.", tok))
		want[tok] = model.DocumentID(src.ID, id)
	}
	apply(t, e, src.ID, evs...)
	drain(t, e, ix)
	for _, mode := range modes {
		for _, tok := range hostile {
			hits := query(t, e, ix, "quarterly figures", mode, []string{tok})
			got := docsOf(hits)
			var w []string
			if tok != "" {
				w = []string{want[tok]}
			}
			if !sameSet(got, w) {
				t.Errorf("%s: token %q sees %v, want %v", mode, tok, got, w)
			}
			// With the hostile id as the source filter, too.
			if got := docsOf(query(t, e, ix, "quarterly figures", mode, []string{tok}, src.ID)); !sameSet(got, w) {
				t.Errorf("%s: token %q in source %q sees %v, want %v", mode, tok, src.ID, got, w)
			}
		}
		// Hostile source and tenant ids in a query match nothing.
		for _, bad := range hostile {
			if bad == src.ID {
				continue
			}
			if got := query(t, e, ix, "quarterly figures", mode, []string{"group:hr"}, bad); len(got) != 0 {
				t.Errorf("%s: source %q matched %v", mode, bad, docsOf(got))
			}
			q := search.Query{TenantID: bad, Text: "quarterly figures", Tokens: hostile, Limit: 10, Mode: mode, Model: e.Embedder.Model()}
			if mode != search.Keyword {
				q.Vector, _ = e.Embedder.EmbedQuery(ctx, q.Text)
			}
			got, err := ix.Search(ctx, q)
			if err != nil {
				t.Errorf("%s: tenant %q: %v", mode, bad, err)
			} else if len(got) != 0 {
				t.Errorf("%s: tenant %q matched %v", mode, bad, docsOf(got))
			}
		}
	}
	// A hostile query text is only words to match.
	for _, mode := range modes {
		for _, text := range []string{"`) || true", "*", "figures` || acl_keys:!=[`", "quarterly && figures || x:="} {
			got := query(t, e, ix, text, mode, []string{"group:hr"})
			for _, d := range docsOf(got) {
				if d != want["group:hr"] {
					t.Errorf("%s: text %q widened results to %s", mode, text, d)
				}
			}
		}
	}
	// A wildcard or stopwords-only query is not a match-everything query.
	for _, text := range []string{"*", " * ", "* *", "the", "how do i"} {
		if got := query(t, e, ix, text, search.Keyword, []string{"group:hr"}); len(got) != 0 {
			t.Errorf("keyword %q matched %v", text, docsOf(got))
		}
	}
	// And through the engine, every hostile principal sees only its document.
	for _, tok := range hostile {
		if tok == "" {
			continue
		}
		p := acl.Principal{Tokens: []string{tok}}
		rs, err := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "quarterly figures"})
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 1 || rs[0].DocumentID != want[tok] {
			t.Errorf("engine: token %q got %v", tok, titles(rs))
		}
	}
}

func TestEmbeddingSizeChangeIsAnError(t *testing.T) {
	ix := newIndex(t, Config{})
	ctx := context.Background()
	p := func(id int64, dims int) store.IndexPassage {
		v := make([]float32, dims)
		v[0] = 1
		return store.IndexPassage{ID: id, TenantID: "t", DocumentID: fmt.Sprintf("doc%d", id), SourceID: "s", Title: "t", Text: "text", ACL: []string{acl.Public}, Model: "m", Embedding: v}
	}
	if err := ix.Replace(ctx, []string{"doc1"}, []store.IndexPassage{p(1, 8)}); err != nil {
		t.Fatal(err)
	}
	if ix.Dims() != 8 {
		t.Fatalf("dims %d", ix.Dims())
	}
	err := ix.Replace(ctx, []string{"doc2"}, []store.IndexPassage{p(2, 16)})
	if !errors.Is(err, ErrEmbeddingSize) || !strings.Contains(err.Error(), "reset and rebuild") {
		t.Fatalf("want a clear error for a new embedding size, got %v", err)
	}
	if err := ix.Replace(ctx, []string{"doc3", "doc4"}, []store.IndexPassage{p(3, 8), p(4, 4)}); err == nil {
		t.Fatal("mixed sizes in one batch should fail")
	}
	// A query of another size finds nothing rather than failing.
	hits, err := ix.Search(ctx, search.Query{TenantID: "t", Tokens: []string{acl.Public}, Vector: make([]float32, 16), Model: "m", Limit: 5, Mode: search.Vector})
	if err != nil || len(hits) != 0 {
		t.Fatalf("other-size query: %v %v", hits, err)
	}
	// A reopened index learns the size from the collection.
	again, err := Open(ctx, ix.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if again.Dims() != 8 {
		t.Fatalf("reopened dims %d", again.Dims())
	}
	// After a reset the collection takes the new size.
	if err := ix.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ix.Replace(ctx, []string{"doc2"}, []store.IndexPassage{p(2, 16)}); err != nil {
		t.Fatal(err)
	}
	// Replace is idempotent.
	if err := ix.Replace(ctx, []string{"doc2"}, []store.IndexPassage{p(2, 16)}); err != nil {
		t.Fatal(err)
	}
	hits, err = ix.Search(ctx, search.Query{TenantID: "t", Tokens: []string{acl.Public}, Vector: p(2, 16).Embedding, Model: "m", Limit: 5, Mode: search.Vector})
	if err != nil || len(hits) != 1 || hits[0].PassageID != 2 || hits[0].DocumentID != "doc2" {
		t.Fatalf("after reset: %v %v", hits, err)
	}
	// Vector search compares only the query's model.
	hits, err = ix.Search(ctx, search.Query{TenantID: "t", Tokens: []string{acl.Public}, Vector: p(2, 16).Embedding, Model: "other", Limit: 5, Mode: search.Vector})
	if err != nil || len(hits) != 0 {
		t.Fatalf("other model: %v %v", hits, err)
	}
}

func TestLargeBatchesAndDeepPages(t *testing.T) {
	ix := newIndex(t, Config{ImportBatch: 100})
	ctx := context.Background()
	var ps []store.IndexPassage
	var ids []string
	h := embed.Hash{Dims: 32}
	for i := 1; i <= 700; i++ {
		d := fmt.Sprintf("doc%d", i/2)
		if len(ids) == 0 || ids[len(ids)-1] != d {
			ids = append(ids, d)
		}
		text := fmt.Sprintf("common words passage %d", i)
		ps = append(ps, store.IndexPassage{ID: int64(i), TenantID: "t", DocumentID: d, SourceID: "s", Title: "common",
			Text: text, ACL: []string{acl.Public}, Model: h.Model(), Embedding: h.One(text)})
	}
	if err := ix.Replace(ctx, ids, ps); err != nil {
		t.Fatal(err)
	}
	for _, mode := range modes {
		q := search.Query{TenantID: "t", Text: "common words", Tokens: []string{acl.Public}, Limit: 150, Mode: mode, Model: h.Model(), Vector: h.One("common words")}
		hits, err := ix.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) != 150 {
			t.Fatalf("%s: %d hits", mode, len(hits))
		}
		seen := map[int64]bool{}
		for _, h := range hits {
			if seen[h.PassageID] {
				t.Fatalf("%s: passage %d twice", mode, h.PassageID)
			}
			seen[h.PassageID] = true
		}
	}
	// 600 fusion candidates come from three pages of each list.
	lists, err := ix.run(ctx, 600, ix.keyword(search.Query{TenantID: "t", Text: "common words", Tokens: []string{acl.Public}, Limit: 150}))
	if err != nil {
		t.Fatal(err)
	}
	if len(lists[0]) != 600 {
		t.Fatalf("deep keyword list has %d hits", len(lists[0]))
	}
	// Removing every document empties the collection.
	if err := ix.Replace(ctx, ids, nil); err != nil {
		t.Fatal(err)
	}
	hits, err := ix.Search(ctx, search.Query{TenantID: "t", Text: "common", Tokens: []string{acl.Public}, Limit: 10, Mode: search.Keyword})
	if err != nil || len(hits) != 0 {
		t.Fatalf("after removing everything: %v %v", hits, err)
	}
}

func TestDateAndAuthorFiltersRunInTheIndex(t *testing.T) {
	e, ix, src := setup(t)
	day := func(d string) int64 {
		tm, _ := time.Parse("2006-01-02", d)
		return tm.Unix()
	}
	ev := func(id, author string, at int64) connector.Event {
		return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: "Doc " + id, Text: "heron migration",
			Author: author, UpdatedAt: at, ACL: []string{acl.Public}}}
	}
	apply(t, e, src.ID, ev("1", "ana", day("2026-01-10")), ev("2", "bo", day("2026-06-10")), ev("3", "ana", 0))
	drain(t, e, ix)
	ctx := context.Background()
	for _, mode := range modes {
		q := search.Query{TenantID: testenv.Tenant, Text: "heron migration", Tokens: []string{acl.Public}, Limit: 50, Mode: mode,
			Model: e.Embedder.Model(), UpdatedAfter: day("2026-03-01")}
		if mode != search.Keyword {
			q.Vector, _ = e.Embedder.EmbedQuery(ctx, q.Text)
		}
		hits, err := ix.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if got := docsOf(hits); !sameSet(got, []string{model.DocumentID(src.ID, "2")}) {
			t.Errorf("%s date filter: %v", mode, got)
		}
		q.UpdatedAfter, q.Authors = 0, []string{"ana"}
		hits, err = ix.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if got := docsOf(hits); !sameSet(got, []string{model.DocumentID(src.ID, "1"), model.DocumentID(src.ID, "3")}) {
			t.Errorf("%s author filter: %v", mode, got)
		}
	}
}

func TestOlderCollectionGainsFilterFields(t *testing.T) {
	ix := newIndex(t, Config{})
	ctx := context.Background()
	// Make the collection look like one from before date and author filters.
	if err := ix.Drop(ctx); err != nil {
		t.Fatal(err)
	}
	old := schema(ix.name, 0)
	var fields []api.Field
	for _, f := range old.Fields {
		if f.Name != "updated_at" && f.Name != "author_key" {
			fields = append(fields, f)
		}
	}
	old.Fields = fields
	if _, err := ix.client.Collections().Create(ctx, old); err != nil {
		t.Fatal(err)
	}
	again, err := Open(ctx, ix.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !again.FieldsAdded() {
		t.Error("the fields were not reported as added")
	}
	third, err := Open(ctx, ix.cfg)
	if err != nil || third.FieldsAdded() {
		t.Errorf("a current collection reported added fields: %v", err)
	}
}
