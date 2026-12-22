package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

func doc(id, title, text string, acl ...string) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: title, Text: text, ACL: acl}}
}

func titles(rs []engine.Result) string {
	var t []string
	for _, r := range rs {
		t = append(t, r.Title)
	}
	return strings.Join(t, ",")
}

func TestSearchRespectsPermissionsInEveryMode(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	_, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		doc("1", "Travel policy", "Book economy flights for travel under six hours.", acl.Public),
		doc("2", "Salary bands", "Engineering salary bands for travel staff.", "group:docs:hr"),
		doc("3", "Ana's notes", "Flights to Lisbon for the offsite travel.", "user:ana@example.com"),
		connector.Group{Group: "group:docs:hr", Members: []string{"Hana@Example.com"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		who  string
		want string
	}{
		{"", "Travel policy"},
		{"bob@example.com", "Travel policy"},
		{"hana@example.com", "Salary bands,Travel policy"},
		{"ana@example.com", "Ana's notes,Travel policy"},
	}
	for _, mode := range []search.Mode{search.Hybrid, search.Keyword, search.Vector} {
		for _, c := range cases {
			p, err := e.Principal(ctx, testenv.Tenant, c.who)
			if err != nil {
				t.Fatal(err)
			}
			rs, err := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "travel", Mode: mode})
			if err != nil {
				t.Fatal(err)
			}
			got := strings.Split(titles(rs), ",")
			want := strings.Split(c.want, ",")
			if !sameSet(got, want) {
				t.Errorf("%s as %q: got %v, want %v", mode, c.who, got, want)
			}
		}
	}
}

func sameSet(a, b []string) bool {
	m := map[string]int{}
	for _, x := range a {
		m[x]++
	}
	for _, x := range b {
		m[x]--
	}
	for _, v := range m {
		if v != 0 {
			return false
		}
	}
	return true
}

func TestUnchangedDocumentsAreSkippedAndACLChangesApply(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	ev := doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com")
	st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{ev})
	if err != nil || st.Upserted != 1 {
		t.Fatalf("%+v %v", st, err)
	}
	if st, _ = e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{ev}); st.Unchanged != 1 {
		t.Fatalf("expected unchanged, got %+v", st)
	}
	p, _ := e.Principal(ctx, testenv.Tenant, "b@x.com")
	if rs, _ := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "roadmap"}); len(rs) != 0 {
		t.Fatalf("b should not see it yet: %v", titles(rs))
	}
	shared := doc("1", "Roadmap", "Next quarter we ship search.", "user:a@x.com", "domain:x.com")
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{shared}); err != nil {
		t.Fatal(err)
	}
	if rs, _ := e.Search(ctx, testenv.Tenant, p, engine.Request{Query: "roadmap"}); titles(rs) != "Roadmap" {
		t.Fatalf("b should see it after sharing: %v", titles(rs))
	}
}

func TestRetainRangeAndDelete(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	var evs []connector.Event
	for _, id := range []string{"a1", "a2", "b1", "b2"} {
		evs = append(evs, doc(id, "Doc "+id, "text "+id, acl.Public))
	}
	evs = append(evs,
		connector.RetainRange{From: "a", To: "b", Keep: []string{"a1"}},
		connector.Delete{ExternalID: "b2"},
	)
	st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, evs)
	if err != nil || st.Deleted != 2 {
		t.Fatalf("%+v %v", st, err)
	}
	ids, _ := e.Store.ExternalIDs(ctx, src.ID)
	if strings.Join(ids, ",") != "a1,b1" {
		t.Fatalf("left %v", ids)
	}
}

func TestFetchHidesWhatYouCannotSee(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{doc("1", "Secret", "body text", "user:a@x.com")})
	a, _ := e.Principal(ctx, testenv.Tenant, "a@x.com")
	b, _ := e.Principal(ctx, testenv.Tenant, "b@x.com")
	rs, _ := e.Search(ctx, testenv.Tenant, a, engine.Request{Query: "secret"})
	if len(rs) != 1 {
		t.Fatal("a should find it")
	}
	if d, err := e.Fetch(ctx, testenv.Tenant, a, rs[0].DocumentID); err != nil || d.Body != "body text" {
		t.Fatalf("%v %v", d, err)
	}
	if _, err := e.Fetch(ctx, testenv.Tenant, b, rs[0].DocumentID); err != store.ErrNotFound {
		t.Fatalf("b fetch: %v", err)
	}
}

func TestStaleFenceIsRefused(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "files", "files")
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", 60e9)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.Store.BeginSync(ctx, src.ID, "b", 60e9); err != store.ErrFenced {
		t.Fatalf("second run should be refused: %v", err)
	}
	e.Store.EndSync(ctx, f, nil)
	f2, _, err := e.Store.BeginSync(ctx, src.ID, "b", 60e9)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, f, testenv.Tenant, src.ID, []connector.Event{connector.Retain{}}); err != store.ErrFenced {
		t.Fatalf("old run's write should be fenced: %v", err)
	}
	if err := e.Store.SaveCursor(ctx, f, "x"); err != store.ErrFenced {
		t.Fatalf("old run's cursor should be fenced: %v", err)
	}
	if err := e.Store.SaveCursor(ctx, f2, "y"); err != nil {
		t.Fatal(err)
	}
}

func apply(t *testing.T, e *engine.Engine, src string, evs ...connector.Event) engine.Stats {
	t.Helper()
	st, err := e.Apply(context.Background(), store.Fence{}, testenv.Tenant, src, evs)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func find(t *testing.T, e *engine.Engine, who, q string, limit int) []engine.Result {
	t.Helper()
	p, err := e.Principal(context.Background(), testenv.Tenant, who)
	if err != nil {
		t.Fatal(err)
	}
	rs, err := e.Search(context.Background(), testenv.Tenant, p, engine.Request{Query: q, Limit: limit})
	if err != nil {
		t.Fatal(err)
	}
	return rs
}

func TestLastVersionInABatchWins(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	private := doc("1", "Salaries", "secret salary table", "user:a@x.com")
	apply(t, e, src.ID, private)
	apply(t, e, src.ID, doc("1", "Salaries", "secret salary table", acl.Public), private)
	if rs := find(t, e, "b@x.com", "salary", 10); len(rs) != 0 {
		t.Fatalf("the last event made it private, but b finds %q", titles(rs))
	}
}

func TestUnreadableFileDropsTheOldTextAndACL(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	apply(t, e, src.ID, doc("1", "Plan", "merger plan details", acl.Public))
	apply(t, e, src.ID, connector.Upsert{Doc: connector.Document{ExternalID: "1", Title: "Plan", ACL: []string{"user:a@x.com"},
		File: &connector.File{Name: "plan.pdf", Content: []byte("encrypted")}}})
	if rs := find(t, e, "b@x.com", "merger plan", 10); len(rs) != 0 {
		t.Fatalf("access was narrowed, but b still finds %q", titles(rs))
	}
	rs := find(t, e, "a@x.com", "plan", 10)
	if titles(rs) != "Plan" || strings.Contains(rs[0].Passages[0].Text, "merger") {
		t.Fatalf("a should find it by title, without the replaced text: %+v", rs)
	}
}

func TestOneLongDocumentDoesNotCrowdOutOthers(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	long := strings.Repeat("travel policy flights hotels ", 5000)
	evs := []connector.Event{doc("long", "Travel handbook", long, acl.Public)}
	for i := range 9 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprintf("Note %d", i), "a travel note about something else entirely, number "+fmt.Sprint(i), acl.Public))
	}
	apply(t, e, src.ID, evs...)
	if rs := find(t, e, "b@x.com", "travel policy", 10); len(rs) != 10 {
		t.Fatalf("10 documents match but only %d returned: %v", len(rs), titles(rs))
	}
}

// Showing many passages of each document leaves room for as many documents.
func TestManyPassagesPerDocumentStillFillThePage(t *testing.T) {
	e := testenv.Engine(t)
	e.Limits.PassagesPerDoc = 10
	src := testenv.Source(t, e, "push", "docs")
	var evs []connector.Event
	for i := range 12 {
		evs = append(evs, doc(fmt.Sprint(i), fmt.Sprint("Doc ", i), strings.Repeat("vacation policy details ", 1000), acl.Public))
	}
	apply(t, e, src.ID, evs...)
	rs, err := e.Search(context.Background(), testenv.Tenant, acl.Anonymous(), engine.Request{Query: "vacation policy", Limit: 10, Mode: search.Keyword})
	if err != nil || len(rs) != 10 {
		t.Fatalf("%d documents of the 10 asked for (%v)", len(rs), err)
	}
}

type brokenQuery struct{ embed.Embedder }

func (brokenQuery) EmbedQuery(context.Context, string) ([]float32, error) {
	return nil, errors.New("embeddings endpoint down")
}

func TestSearchFallsBackToKeywordsWhenEmbeddingsFail(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	apply(t, e, src.ID, doc("1", "Travel policy", "Book flights", acl.Public))
	e.Embedder = brokenQuery{e.Embedder}
	p, _ := e.Principal(context.Background(), testenv.Tenant, "")
	rs, err := e.Search(context.Background(), testenv.Tenant, p, engine.Request{Query: "travel"})
	if err != nil || len(rs) != 1 {
		t.Fatalf("keyword results should still come back: %v %v", titles(rs), err)
	}
}

func TestEmbeddingsTooLongForAVectorIndex(t *testing.T) {
	for _, dims := range []int{2000, 3072, 4096} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			e := testenv.Engine(t)
			e.Embedder = embed.Hash{Dims: dims}
			src := testenv.Source(t, e, "push", "docs")
			apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public), doc("2", "Lunch", "catered on Tuesday", acl.Public))
			rs, err := e.Search(context.Background(), testenv.Tenant, acl.Anonymous(), engine.Request{Query: "north garage", Mode: search.Vector})
			if err != nil || len(rs) != 2 || rs[0].Title != "Parking" {
				t.Fatalf("%v %v", titles(rs), err)
			}
		})
	}
}

func TestKeywordSearchLooksForTheWordsAskedAndTitles(t *testing.T) {
	e := testenv.Engine(t)
	src := testenv.Source(t, e, "push", "docs")
	apply(t, e, src.ID,
		// The words pg_search uses to write a boosted query down as text.
		doc("1", "Credit checks", "The adjusted credit score uses a boost factor for each query.", acl.Public),
		doc("2", "Parking", "Visitors use the north garage.", acl.Public),
	)
	for query, want := range map[string]string{"parking": "Parking", "north garage": "Parking", "credit checks": "Credit checks"} {
		rs, err := e.Search(context.Background(), testenv.Tenant, acl.Anonymous(), engine.Request{Query: query, Mode: search.Keyword})
		if err != nil || titles(rs) != want {
			t.Errorf("%q found %q, want %q (%v)", query, titles(rs), want, err)
		}
	}
}

func TestSourcesOnlySetMembersOfTheirOwnGroups(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	wiki := testenv.Source(t, e, "push", "wiki")
	for _, g := range []string{"group:slack:C0PRIVATE", "group:google:board@acme.com", "group:other:x"} {
		if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, wiki.ID, []connector.Event{
			connector.Group{Group: g, Members: []string{"dev@acme.com"}},
		}); !errors.Is(err, engine.ErrGroupNamespace) {
			t.Errorf("%s: got %v", g, err)
		}
	}
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, wiki.ID, []connector.Event{
		connector.Group{Group: "group:wiki:eng", Members: []string{"dev@acme.com"}},
	}); err != nil {
		t.Fatalf("a source owns its own namespace: %v", err)
	}
	slack := model.Source{Kind: "slack", Name: "slack"}
	if !engine.MayDefineGroup(slack, "group:slack:C1") || engine.MayDefineGroup(slack, "group:google:x@y") {
		t.Fatal("built-in kinds own their namespace only")
	}
	listed := model.Source{Kind: "push", Name: "hris", Config: []byte(`{"group_namespaces":["files"]}`)}
	if !engine.MayDefineGroup(listed, "group:files:finance") {
		t.Fatal("an admin can grant a namespace in config")
	}
}

func TestNULsAreStrippedAndOneBadDocumentDoesNotStallTheBatch(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		doc("1", "No\x00tes", "a\x00b travel", acl.Public),
		doc("2", "Fine", "travel too", acl.Public),
	})
	if err != nil || st.Upserted != 2 {
		t.Fatalf("%+v %v", st, err)
	}
	if rs, err := e.Search(ctx, testenv.Tenant, acl.Anonymous(), engine.Request{Query: "\x00travel", Mode: search.Keyword}); err != nil || len(rs) != 2 {
		t.Fatalf("query with NUL: %v %v", titles(rs), err)
	}
}

func TestWritesAfterTheLeaseEndedAreFenced(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "files", "f")
	f, _, err := e.Store.BeginSync(ctx, src.ID, "a", 60e9)
	if err != nil {
		t.Fatal(err)
	}
	e.Store.EndSync(ctx, f, nil)
	if _, err := e.Apply(ctx, f, testenv.Tenant, src.ID, []connector.Event{doc("1", "Late", "late write", acl.Public)}); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("got %v, want ErrFenced", err)
	}
	if err := e.Store.SetACL(ctx, store.Fence{}, "another-tenant", "doc_x", []string{acl.Public}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("SetACL across tenants: %v", err)
	}
}
