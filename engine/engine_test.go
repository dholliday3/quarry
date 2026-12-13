package engine_test

import (
	"context"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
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
		doc("2", "Salary bands", "Engineering salary bands for travel staff.", "group:hr:all"),
		doc("3", "Ana's notes", "Flights to Lisbon for the offsite travel.", "user:ana@example.com"),
		connector.Group{Group: "group:hr:all", Members: []string{"Hana@Example.com"}},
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
