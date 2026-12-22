package storetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// changeTests are the change log's and lookup's checks, run by Run.
var changeTests = []struct {
	name string
	fn   func(*testing.T, *engine.Engine)
}{
	{"ChangeLogRecordsEveryWritePath", changeLogWritePaths},
	{"ChangeLogPagesAndScopes", changeLogPaging},
	{"ChangeLogKeepsTenantsApart", changeLogTenants},
	{"ChangeLogPrune", changeLogPrune},
	{"ChangeLogAnswersFromTheDocumentNow", changeLogAnswersNow},
	{"ChangeLogAnswersAURIAsLookupDoes", changeLogAnswersAsLookup},
	{"ChangeLogBeforeVersionHashes", changeLogBeforeVersionHashes},
	{"ChangeLogFillsVersionHashesQuietly", changeLogFillsVersionHashes},
	{"ChangeLogTimesAreNeverEarly", changeLogTimes},
	{"ChangeLogCursorsExpire", changeLogCursorsExpire},
	{"GroupsGrantedIn", groupsGrantedIn},
	{"LookupURIs", lookupURIs},
}

// changeLog reads every change after the cursor and returns them with the
// cursor to read from next.
func changeLog(t testing.TB, e *engine.Engine, after store.ChangeCursor, sources ...string) ([]store.Change, store.ChangeCursor) {
	t.Helper()
	var all []store.Change
	for range 1000 {
		p, err := e.Store.Changes(context.Background(), Tenant, after, 500, sources)
		if err != nil {
			t.Fatal(err)
		}
		if p.Next.Max(after) != p.Next {
			t.Fatalf("the cursor went back from %v to %v", after, p.Next)
		}
		all = append(all, p.Changes...)
		after = p.Next
		if !p.More {
			return all, after
		}
	}
	t.Fatal("the change log never ended")
	return nil, after
}

// settleTime bounds how long a test waits for a change to show. On
// Postgres a change shows once every write transaction older than it has
// ended, anywhere on the server, so tests running beside others (other
// packages on the same server) may wait a moment.
const settleTime = 15 * time.Second

// settled reads the changes after the cursor, as changeLog does, waiting
// until there are n of them.
func settled(t testing.TB, e *engine.Engine, after store.ChangeCursor, n int, sources ...string) ([]store.Change, store.ChangeCursor) {
	t.Helper()
	deadline := time.Now().Add(settleTime)
	for {
		got, next := changeLog(t, e, after, sources...)
		if len(got) >= n || time.Now().After(deadline) {
			return got, next
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// describe writes changes as "uri version" or "uri removed", for comparing.
func describe(cs []store.Change) []string {
	out := []string{}
	for _, c := range cs {
		if c.Removed {
			out = append(out, c.URI+" removed")
		} else {
			out = append(out, c.URI+" "+c.Version())
		}
	}
	return out
}

// expect reads the changes after *cur, checks them against want (as
// describe writes them) and moves *cur past them. It waits for the
// changes to show (see settleTime). Expecting none passes at once; a
// change that should not have been logged then fails the next step.
func expect(t *testing.T, e *engine.Engine, cur *store.ChangeCursor, step string, want ...string) []store.Change {
	t.Helper()
	return expectSorted(t, e, cur, step, false, want)
}

// expectAny is expect for changes written in one statement, whose order
// among themselves is not set.
func expectAny(t *testing.T, e *engine.Engine, cur *store.ChangeCursor, step string, want ...string) []store.Change {
	t.Helper()
	return expectSorted(t, e, cur, step, true, want)
}

func expectSorted(t *testing.T, e *engine.Engine, cur *store.ChangeCursor, step string, anyOrder bool, want []string) []store.Change {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	if anyOrder {
		slices.Sort(want)
	}
	deadline := time.Now().Add(settleTime)
	for {
		got, next := changeLog(t, e, *cur)
		d := describe(got)
		if anyOrder {
			slices.Sort(d)
		}
		if slices.Equal(d, want) || time.Now().After(deadline) {
			*cur = next
			if !slices.Equal(d, want) {
				t.Errorf("%s: changes\n  %s\nwant\n  %s", step, strings.Join(d, "\n  "), strings.Join(want, "\n  "))
			}
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// version is the stored document's version.
func version(t testing.TB, e *engine.Engine, docID string) string {
	t.Helper()
	st, err := e.Store.DocStates(context.Background(), []string{docID})
	if err != nil {
		t.Fatal(err)
	}
	s, ok := st[docID]
	if !ok {
		t.Fatalf("document %s is not stored", docID)
	}
	return model.Version(s.VersionHash, s.ACL)
}

func linked(id, title, text, url string, tokens ...string) connector.Event {
	return connector.Upsert{Doc: connector.Document{ExternalID: id, Title: title, Text: text, URL: url, ACL: tokens}}
}

// Every way a document is written, re-permissioned or removed leaves an
// entry; writes that change nothing a reader sees leave none.
func changeLogWritePaths(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	start := time.Now().Unix()
	src := source(t, e, "docs")
	id := func(ext string) string { return model.DocumentID(src.ID, ext) }
	var cur store.ChangeCursor
	expect(t, e, &cur, "an empty log")

	// Inserts: the uri is the url, or the id without one.
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year", "https://wiki.example/1", acl.Public),
		doc("2", "Budget", "the budget", "user:ana@example.com"))
	got := expectAny(t, e, &cur, "insert", "https://wiki.example/1 "+version(t, e, id("1")), id("2")+" "+version(t, e, id("2")))
	slices.SortFunc(got, func(x, y store.Change) int { return strings.Compare(x.URI, y.URI) })
	for i, c := range got {
		want := []string{id("2"), id("1")}[i] // doc_… sorts before https:…
		if c.DocumentID != want || c.SourceID != src.ID || c.Removed {
			t.Errorf("insert entry %d: %+v", i, c)
		}
		// A second either way: the database's clock is not this one.
		if now := time.Now().Unix(); c.At < start-1 || c.At > now+1 {
			t.Errorf("insert entry %d recorded at %d, not in [%d, %d]", i, c.At, start, now)
		}
	}
	if len(got) == 2 && !slices.Equal(got[0].ACL, []string{"user:ana@example.com"}) {
		t.Errorf("the entry's ACL is %v", got[0].ACL)
	}

	// The same content and ACL again: skipped by the engine; and a write
	// that keeps the content hash and the ACL (here a title written
	// directly, with its passages) logs nothing either.
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year", "https://wiki.example/1", acl.Public))
	expect(t, e, &cur, "an unchanged write")
	docs, err := e.Store.Documents(ctx, Tenant, []string{id("1")}, true)
	if err != nil {
		t.Fatal(err)
	}
	d := docs[id("1")]
	d.TenantID, d.Title = Tenant, "Roadmap (renamed)"
	if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, e.Embedder.Model()); err != nil {
		t.Fatal(err)
	}
	expect(t, e, &cur, "a write of the title only")

	// New content.
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year, revised", "https://wiki.example/1", acl.Public))
	expect(t, e, &cur, "new content", "https://wiki.example/1 "+version(t, e, id("1")))

	// ACL changes: the engine's SetACL event, the backend's SetACLs, and an
	// upsert whose ACL alone changed.
	apply(t, e, src.ID, connector.SetACL{ExternalID: "2", ACL: []string{"user:ana@example.com", "user:bob@example.com"}})
	expect(t, e, &cur, "a SetACL event", id("2")+" "+version(t, e, id("2")))
	apply(t, e, src.ID, connector.SetACL{ExternalID: "2", ACL: []string{"user:bob@example.com", "user:ana@example.com"}})
	expect(t, e, &cur, "a SetACL event that changes only the order")
	if _, err := e.Store.SetACLs(ctx, store.Fence{}, Tenant, map[string][]string{id("2"): {acl.Public}}); err != nil {
		t.Fatal(err)
	}
	expect(t, e, &cur, "SetACLs", id("2")+" "+version(t, e, id("2")))
	if _, err := e.Store.SetACLs(ctx, store.Fence{}, Tenant, map[string][]string{id("1"): {"domain:example.com"}, id("2"): {acl.Public}}); err != nil {
		t.Fatal(err)
	}
	expect(t, e, &cur, "SetACLs (one changed)", "https://wiki.example/1 "+version(t, e, id("1")))
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year, revised", "https://wiki.example/1", acl.Public))
	expect(t, e, &cur, "an upsert of a new ACL", "https://wiki.example/1 "+version(t, e, id("1")))

	// A new url: the old uri goes first, then the new one.
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year, revised", "https://wiki.example/one", acl.Public))
	expect(t, e, &cur, "a new url", "https://wiki.example/1 removed", "https://wiki.example/one "+version(t, e, id("1")))
	apply(t, e, src.ID, linked("1", "Roadmap", "Next year, revised", "", acl.Public))
	expect(t, e, &cur, "the url dropped", "https://wiki.example/one removed", id("1")+" "+version(t, e, id("1")))

	// Deletes, retains and the rebuild of an upgrade.
	apply(t, e, src.ID, doc("3", "Three", "three", acl.Public), doc("4", "Four", "four", acl.Public), doc("5", "Five", "five", acl.Public))
	expectAny(t, e, &cur, "three inserts", id("3")+" "+version(t, e, id("3")), id("4")+" "+version(t, e, id("4")), id("5")+" "+version(t, e, id("5")))
	apply(t, e, src.ID, connector.Delete{ExternalID: "2"})
	expect(t, e, &cur, "a delete", id("2")+" removed")
	apply(t, e, src.ID, connector.RetainRange{From: "3", To: "5", Keep: []string{"3"}})
	expect(t, e, &cur, "a retain", id("4")+" removed")
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	before := map[string]string{}
	stored, err := e.Store.DocStates(ctx, []string{id("1"), id("3"), id("5")})
	if err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{"1", "3", "5"} {
		before[ext] = version(t, e, id(ext))
	}
	e.Embedder = &hookedEmbedder{Embedder: e.Embedder, model: e.Embedder.Model() + "-next"}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	// A version covers what readers see, not how it is indexed: a rebuild
	// for a new embedding model rewrites every document (a new content
	// hash), keeps every version and logs nothing.
	rebuilt, err := e.Store.DocStates(ctx, []string{id("1"), id("3"), id("5")})
	if err != nil {
		t.Fatal(err)
	}
	for _, ext := range []string{"1", "3", "5"} {
		if rebuilt[id(ext)].ContentHash == stored[id(ext)].ContentHash {
			t.Errorf("document %s was not rebuilt", ext)
		}
		if v := version(t, e, id(ext)); v != before[ext] {
			t.Errorf("document %s: version %s after the rebuild, %s before", ext, v, before[ext])
		}
	}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	// Then a write, so a rebuild's entries, had it logged any, would show
	// before it.
	apply(t, e, src.ID, doc("6", "Six", "six", acl.Public))
	expect(t, e, &cur, "an upgrade's rebuild, then a write", id("6")+" "+version(t, e, id("6")))

	// Deleting the source removes what it held.
	if err := e.Store.DeleteSource(ctx, Tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	got = expectAny(t, e, &cur, "a deleted source", id("1")+" removed", id("3")+" removed", id("5")+" removed", id("6")+" removed")
	for _, c := range got {
		if c.SourceID != src.ID || !c.Removed || c.At < start-1 {
			t.Errorf("removal entry %+v", c)
		}
	}
}

// Pages come oldest first and end with more=false; a source filter skips
// other sources' entries and its cursor still moves past them.
func changeLogPaging(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	a, b := source(t, e, "a"), source(t, e, "b")
	var want []string
	for i := range 5 {
		ext := fmt.Sprint(i)
		apply(t, e, a.ID, doc(ext, "A"+ext, "text", acl.Public))
		want = append(want, model.DocumentID(a.ID, ext))
		if i < 3 {
			apply(t, e, b.ID, doc(ext, "B"+ext, "text", acl.Public))
			want = append(want, model.DocumentID(b.ID, ext))
		}
	}
	settled(t, e, store.ChangeCursor{}, len(want))
	var got []string
	var cur store.ChangeCursor
	pages := 0
	for {
		p, err := e.Store.Changes(ctx, Tenant, cur, 3, nil)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if len(p.Changes) > 3 || (p.More && len(p.Changes) != 3) {
			t.Fatalf("page %d: %d changes, more %v", pages, len(p.Changes), p.More)
		}
		for _, c := range p.Changes {
			got = append(got, c.DocumentID)
		}
		cur = p.Next
		if !p.More {
			break
		}
	}
	if !slices.Equal(got, want) || pages != 3 {
		t.Errorf("in %d pages: %v, want %v", pages, got, want)
	}
	// Nothing new: no changes, and the same cursor, so polling works.
	p, err := e.Store.Changes(ctx, Tenant, cur, 3, nil)
	if err != nil || len(p.Changes) != 0 || p.More || p.Next != cur {
		t.Errorf("polling with nothing new: %+v, %v (cursor was %v)", p, err, cur)
	}
	// A cursor round-trips as text.
	if back, err := store.ParseChangeCursor(cur.String()); err != nil || back != cur {
		t.Errorf("cursor %v as %q read back as %v, %v", cur, cur.String(), back, err)
	}

	// Only a's entries, and the cursor moves past b's.
	only, end := changeLog(t, e, store.ChangeCursor{}, a.ID)
	if len(only) != 5 || slices.ContainsFunc(only, func(c store.Change) bool { return c.SourceID != a.ID }) {
		t.Errorf("a's changes: %v", describe(only))
	}
	apply(t, e, b.ID, doc("9", "B9", "text", acl.Public))
	settled(t, e, end, 1, b.ID)
	p, err = e.Store.Changes(ctx, Tenant, end, 500, []string{a.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Changes) != 0 {
		t.Errorf("b's change shown when asking for a: %v", describe(p.Changes))
	}
	// The cursor moved past b's change: b's reader still sees it, a's
	// never does.
	if seen, _ := changeLog(t, e, end, b.ID); len(seen) != 1 {
		t.Errorf("b's reader after a's cursor: %v", describe(seen))
	}
	if seen, _ := changeLog(t, e, p.Next, b.ID); len(seen) != 0 {
		t.Errorf("a's cursor did not move past b's change: %v", describe(seen))
	}
	apply(t, e, a.ID, doc("9", "A9", "text", acl.Public))
	if seen, _ := settled(t, e, p.Next, 1, a.ID); len(seen) != 1 || seen[0].DocumentID != model.DocumentID(a.ID, "9") {
		t.Errorf("a's next change: %v", describe(seen))
	}
}

// Another tenant's changes are not in this tenant's log.
func changeLogTenants(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	theirs, err := e.Store.CreateSource(ctx, model.Source{TenantID: "other", Kind: "push", Name: "docs"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, "other", theirs.ID, []connector.Event{doc("1", "Theirs", "text", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	mine := source(t, e, "docs")
	apply(t, e, mine.ID, doc("1", "Mine", "text", acl.Public))
	got, _ := settled(t, e, store.ChangeCursor{}, 1)
	if len(got) != 1 || got[0].SourceID != mine.ID {
		t.Errorf("this tenant's log: %v", describe(got))
	}
}

// Pruning removes entries recorded before the time, and only those.
func changeLogPrune(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	apply(t, e, src.ID, doc("1", "One", "text", acl.Public), doc("2", "Two", "text", acl.Public))
	if n, err := e.Store.PruneChanges(ctx, time.Now().Add(-time.Hour)); err != nil || n != 0 {
		t.Errorf("pruning before the entries: %d, %v", n, err)
	}
	got, end := settled(t, e, store.ChangeCursor{}, 2)
	if len(got) != 2 {
		t.Fatalf("before pruning: %v", describe(got))
	}
	if n, err := e.Store.PruneChanges(ctx, time.Now().Add(time.Hour)); err != nil || n != 2 {
		t.Errorf("pruning after the entries: %d, %v", n, err)
	}
	if got, _ := changeLog(t, e, store.ChangeCursor{}); len(got) != 0 {
		t.Errorf("after pruning: %v", describe(got))
	}
	// Writing after a prune goes on from where the log was.
	apply(t, e, src.ID, doc("3", "Three", "text", acl.Public))
	if got, _ := settled(t, e, end, 1); len(got) != 1 || got[0].DocumentID != model.DocumentID(src.ID, "3") {
		t.Errorf("after pruning, a reader's next change: %v", describe(got))
	}
}

// A uri finds documents by url, all of them in id order, then by id.
func lookupURIs(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	a, b := source(t, e, "a"), source(t, e, "b")
	apply(t, e, a.ID, linked("1", "Shared", "text", "https://docs.example/shared", acl.Public),
		doc("2", "No url", "text", "user:ana@example.com"))
	apply(t, e, b.ID, linked("1", "Shared too", "text", "https://docs.example/shared", "group:b:eng"))
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	theirs, err := e.Store.CreateSource(ctx, model.Source{TenantID: "other", Kind: "push", Name: "docs"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, "other", theirs.ID, []connector.Event{
		linked("1", "Theirs", "text", "https://docs.example/theirs", acl.Public)}); err != nil {
		t.Fatal(err)
	}
	shared := []string{model.DocumentID(a.ID, "1"), model.DocumentID(b.ID, "1")}
	slices.Sort(shared)
	noURL := model.DocumentID(a.ID, "2")
	got, err := e.Store.LookupURIs(ctx, Tenant, []string{"https://docs.example/shared", noURL, "https://docs.example/missing",
		"https://docs.example/theirs", model.DocumentID(theirs.ID, "1"), shared[0]})
	if err != nil {
		t.Fatal(err)
	}
	ids := func(ds []model.Document) []string {
		out := []string{}
		for _, d := range ds {
			out = append(out, d.ID)
		}
		return out
	}
	if g := ids(got["https://docs.example/shared"]); !slices.Equal(g, shared) {
		t.Errorf("by url: %v, want %v", g, shared)
	}
	if g := ids(got[noURL]); !slices.Equal(g, []string{noURL}) {
		t.Errorf("by id: %v", g)
	}
	if g := ids(got[shared[0]]); !slices.Equal(g, []string{shared[0]}) {
		t.Errorf("by the id of a document with a url: %v", g)
	}
	for _, missing := range []string{"https://docs.example/missing", "https://docs.example/theirs", model.DocumentID(theirs.ID, "1")} {
		if _, ok := got[missing]; ok {
			t.Errorf("%s matched %v", missing, ids(got[missing]))
		}
	}
	d := got[noURL][0]
	st, err := e.Store.DocStates(ctx, []string{noURL})
	if err != nil {
		t.Fatal(err)
	}
	if d.SourceID != a.ID || d.ContentHash != st[noURL].ContentHash || d.VersionHash == "" || d.VersionHash != st[noURL].VersionHash || !slices.Equal(d.ACL, []string{"user:ana@example.com"}) || d.Body != "" {
		t.Errorf("looked up %+v", d)
	}
	if got, err := e.Store.LookupURIs(ctx, Tenant, []string{}); err != nil || len(got) != 0 {
		t.Errorf("no uris: %v, %v", got, err)
	}
}

// An entry is answered from the document as it is when read: an older
// entry read on its own page shows the later version, and a page holds
// each uri once.
func changeLogAnswersNow(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	id := model.DocumentID(src.ID, "1")
	apply(t, e, src.ID, linked("1", "One", "first", "https://wiki.example/1", acl.Public))
	apply(t, e, src.ID, linked("1", "One", "second", "https://wiki.example/1", acl.Public))
	apply(t, e, src.ID, doc("2", "Two", "two", acl.Public))
	apply(t, e, src.ID, connector.Delete{ExternalID: "2"})
	now := "https://wiki.example/1 " + version(t, e, id)
	all, _ := settled(t, e, store.ChangeCursor{}, 2)
	if d := describe(all); !slices.Equal(d, []string{now, model.DocumentID(src.ID, "2") + " removed"}) {
		t.Errorf("in one page: %v", d)
	}
	// The first entry alone, on a page of one, is the document now.
	p, err := e.Store.Changes(ctx, Tenant, store.ChangeCursor{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := describe(p.Changes); !p.More || !slices.Equal(d, []string{now}) {
		t.Errorf("the first entry on its own: %v, more %v", d, p.More)
	}
	// Each entry of a uri gives the time of its last change, the time of
	// the state it reports.
	second, _ := changeLog(t, e, p.Next)
	if len(second) == 0 || second[0].URI != "https://wiki.example/1" || p.Changes[0].At != second[0].At {
		t.Errorf("entries of one state at different times: %+v then %+v", p.Changes, second)
	}
	// A new url: the old uri reads as removed under every entry it has.
	apply(t, e, src.ID, linked("1", "One", "second", "https://wiki.example/one", acl.Public))
	settled(t, e, store.ChangeCursor{}, 3)
	p, err = e.Store.Changes(ctx, Tenant, store.ChangeCursor{}, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d := describe(p.Changes); !slices.Equal(d, []string{"https://wiki.example/1 removed"}) {
		t.Errorf("the first entry after a new url: %v", d)
	}
}

// A document stored before documents had a version hash has none until
// the source writes it again: an upgrade's rebuild leaves it without one
// and logs nothing, and the source's next new content fills it in and is
// logged.
func changeLogBeforeVersionHashes(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	id := model.DocumentID(src.ID, "1")
	apply(t, e, src.ID, doc("1", "One", "first", acl.Public))
	docs, err := e.Store.Documents(ctx, Tenant, []string{id}, true)
	if err != nil {
		t.Fatal(err)
	}
	d := docs[id]
	if d.VersionHash == "" {
		t.Fatal("a document written without a version hash")
	}
	// As stored before the column: no version hash.
	d.TenantID, d.VersionHash = Tenant, ""
	if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, e.Embedder.Model()); err != nil {
		t.Fatal(err)
	}
	var cur store.ChangeCursor
	expect(t, e, &cur, "the version hash taken away", id+" "+model.Version("", d.ACL))
	stored := func() store.DocState {
		t.Helper()
		st, err := e.Store.DocStates(ctx, []string{id})
		if err != nil {
			t.Fatal(err)
		}
		return st[id]
	}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	before := stored()
	e.Embedder = &hookedEmbedder{Embedder: e.Embedder, model: e.Embedder.Model() + "-next"}
	if err := e.Upgrade(ctx, Tenant); err != nil {
		t.Fatal(err)
	}
	if after := stored(); after.ContentHash == before.ContentHash || after.VersionHash != "" {
		t.Errorf("rebuilt: %+v, before %+v", after, before)
	}
	apply(t, e, src.ID, doc("1", "One", "second", acl.Public))
	expect(t, e, &cur, "a rebuild, then new content", id+" "+version(t, e, id))
	if stored().VersionHash == "" {
		t.Error("new content left the version hash empty")
	}
}

// A change is dated no earlier than the second it was written in, rounded
// up: a client compares it with times it took itself, and a change after
// one of those must not read as before it.
func changeLogTimes(t *testing.T, e *engine.Engine) {
	src := source(t, e, "docs")
	ceil := func(at time.Time) int64 {
		if at.Equal(at.Truncate(time.Second)) {
			return at.Unix()
		}
		return at.Unix() + 1
	}
	var cur store.ChangeCursor
	for i := range 3 {
		ext := fmt.Sprint(i)
		before := time.Now()
		apply(t, e, src.ID, doc(ext, "Doc", "text", acl.Public))
		after := time.Now()
		got := expect(t, e, &cur, "write "+ext, model.DocumentID(src.ID, ext)+" "+version(t, e, model.DocumentID(src.ID, ext)))
		if len(got) == 1 && (got[0].At < ceil(before) || got[0].At > ceil(after)) {
			t.Errorf("written between %v and %v, dated %d (%v)", before, after, got[0].At, time.Unix(got[0].At, 0))
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// A cursor of another log, or from before an entry since pruned, has
// expired; one at or after every entry pruned reads on.
func changeLogCursorsExpire(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	expired := func(after store.ChangeCursor, what string) {
		t.Helper()
		if _, err := e.Store.Changes(ctx, Tenant, after, 10, nil); !errors.Is(err, store.ErrCursorExpired) {
			t.Errorf("%s: %v, want expired", what, err)
		}
	}
	reads := func(after store.ChangeCursor, what string) {
		t.Helper()
		if _, err := e.Store.Changes(ctx, Tenant, after, 10, nil); err != nil {
			t.Errorf("%s: %v", what, err)
		}
	}
	empty, err := e.Store.Changes(ctx, Tenant, store.ChangeCursor{}, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if empty.Next.Log == "" {
		t.Fatal("a cursor that names no log")
	}
	other := empty.Next
	other.Log = "0123456789abcdef"
	expired(other, "another log's cursor")

	// Entries a second apart, so a prune can take the first alone.
	apply(t, e, src.ID, doc("1", "One", "one", acl.Public))
	settled(t, e, empty.Next, 1)
	first, err := e.Store.Changes(ctx, Tenant, empty.Next, 10, nil)
	if err != nil || len(first.Changes) != 1 {
		t.Fatalf("the first entry: %+v, %v", first, err)
	}
	time.Sleep(time.Until(time.Unix(first.Changes[0].At, 0)) + 50*time.Millisecond)
	apply(t, e, src.ID, doc("2", "Two", "two", acl.Public))
	settled(t, e, first.Next, 1)
	// Exactly at the first entry: a page of one with more to come ends there.
	at, err := e.Store.Changes(ctx, Tenant, empty.Next, 1, nil)
	if err != nil || !at.More {
		t.Fatalf("a page of one: %+v, %v", at, err)
	}
	all, end := changeLog(t, e, store.ChangeCursor{})
	if len(all) != 2 || all[1].At <= all[0].At {
		t.Fatalf("entries %+v", all)
	}
	if n, err := e.Store.PruneChanges(ctx, time.Unix(all[1].At, 0)); err != nil || n != 1 {
		t.Fatalf("pruning the first entry: %d, %v", n, err)
	}
	expired(empty.Next, "a cursor before the entry pruned")
	if p, err := e.Store.Changes(ctx, Tenant, at.Next, 10, nil); err != nil || len(p.Changes) != 1 || p.Changes[0].DocumentID != model.DocumentID(src.ID, "2") {
		t.Errorf("a cursor at the entry pruned: %+v, %v", p, err)
	}
	reads(end, "a cursor after it")
	reads(store.ChangeCursor{}, "no cursor")
	if got, _ := changeLog(t, e, store.ChangeCursor{}); len(got) != 1 {
		t.Errorf("from the start after pruning: %v", describe(got))
	}
	// Another tenant's prune is not this tenant's.
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	if p, err := e.Store.Changes(ctx, "other", empty.Next, 10, nil); err != nil || len(p.Changes) != 0 {
		t.Errorf("another tenant: %+v, %v", p, err)
	}
}

// GroupsGrantedIn keeps the groups some document of the listed sources is
// shared with, whichever source set their members: an identity source
// outside the list (as google_groups is for Drive) counts.
func groupsGrantedIn(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	idp, drive, wiki := source(t, e, "idp"), source(t, e, "drive"), source(t, e, "wiki")
	for _, g := range []string{"group:idp:eng", "group:idp:sales", "group:idp:unused"} {
		if err := e.Store.SetGroup(ctx, store.Fence{}, Tenant, idp.ID, g, []string{"Ann@Acme.com"}); err != nil {
			t.Fatal(err)
		}
	}
	apply(t, e, drive.ID, doc("1", "Plan", "text", "group:idp:eng", "user:bob@acme.com"),
		doc("2", "Notes", "text", "group:idp:eng"))
	apply(t, e, wiki.ID, doc("1", "Deals", "text", "group:idp:sales"))
	// Another tenant's document is no grant here.
	if err := e.Store.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	theirs, err := e.Store.CreateSource(ctx, model.Source{TenantID: "other", Kind: "push", Name: "idp"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Apply(ctx, store.Fence{}, "other", theirs.ID, []connector.Event{doc("1", "Theirs", "text", "group:idp:unused")}); err != nil {
		t.Fatal(err)
	}
	held, err := e.Store.GroupsOf(ctx, Tenant, "ann@acme.com")
	if err != nil || len(held) != 3 {
		t.Fatalf("ann's groups: %v, %v", held, err)
	}
	for _, tc := range []struct {
		sources []string
		want    []string
	}{
		{[]string{drive.ID}, []string{"group:idp:eng"}},
		{[]string{wiki.ID}, []string{"group:idp:sales"}},
		{[]string{drive.ID, wiki.ID}, []string{"group:idp:eng", "group:idp:sales"}},
		{[]string{idp.ID}, nil}, // the identity source holds no documents
		{[]string{theirs.ID}, nil},
		{[]string{"src_none"}, nil},
		{nil, nil},
	} {
		got, err := e.Store.GroupsGrantedIn(ctx, Tenant, held, tc.sources)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 || len(tc.want) != 0 {
			if !slices.Equal(got, tc.want) {
				t.Errorf("in %v: %v, want %v", tc.sources, got, tc.want)
			}
		}
	}
	if got, err := e.Store.GroupsGrantedIn(ctx, Tenant, nil, []string{drive.ID}); err != nil || len(got) != 0 {
		t.Errorf("no groups: %v, %v", got, err)
	}
}

// A uri several documents share is answered as lookup answers it: from
// the first document by id whose url it is, else the one whose id it is,
// and removed only when none has it; among the sources read, so a scoped
// read never shows another source's document.
func changeLogAnswersAsLookup(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	const shared = "https://docs.example/shared"
	a, b := source(t, e, "a"), source(t, e, "b")
	apply(t, e, a.ID, linked("1", "A", "from a", shared, acl.Public))
	apply(t, e, b.ID, linked("1", "B", "from b", shared, "group:b:eng"))
	ids := map[string]string{a.ID: model.DocumentID(a.ID, "1"), b.ID: model.DocumentID(b.ID, "1")}
	// first is the source whose document lookup answers with; second, the
	// other.
	first, second := a.ID, b.ID
	if ids[b.ID] < ids[a.ID] {
		first, second = b.ID, a.ID
	}
	lookedUp := func() string {
		t.Helper()
		got, err := e.Store.LookupURIs(ctx, Tenant, []string{shared})
		if err != nil {
			t.Fatal(err)
		}
		if len(got[shared]) == 0 {
			return shared + " removed"
		}
		d := got[shared][0]
		return shared + " " + model.Version(d.VersionHash, d.ACL)
	}
	if want := shared + " " + version(t, e, ids[first]); lookedUp() != want {
		t.Fatalf("lookup: %s, want %s", lookedUp(), want)
	}
	// Each entry, whichever document wrote it, is the first document now.
	all, end := settled(t, e, store.ChangeCursor{}, 1)
	if d := describe(all); !slices.Equal(d, []string{lookedUp()}) {
		t.Errorf("both written: %v, want %v", d, lookedUp())
	}
	var after store.ChangeCursor
	for i := range 2 {
		p, err := e.Store.Changes(ctx, Tenant, after, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if d := describe(p.Changes); !slices.Equal(d, []string{lookedUp()}) {
			t.Errorf("entry %d alone: %v, want %v", i, d, lookedUp())
		}
		after = p.Next
	}
	// A scoped read answers from its own sources' documents only.
	if got, _ := changeLog(t, e, store.ChangeCursor{}, second); !slices.Equal(describe(got), []string{shared + " " + version(t, e, ids[second])}) {
		t.Errorf("scoped to the second: %v, want %s", describe(got), version(t, e, ids[second]))
	}
	// The first document gone: the uri is the second's now, not removed.
	apply(t, e, first, connector.Delete{ExternalID: "1"})
	expect(t, e, &end, "the first document deleted", shared+" "+version(t, e, ids[second]))
	if got, _ := changeLog(t, e, store.ChangeCursor{}); !slices.Equal(describe(got), []string{lookedUp()}) {
		t.Errorf("from the start: %v, want %v", describe(got), lookedUp())
	}
	// Scoped to the first source, whose document is gone, the uri is
	// removed, though another source's document still has it.
	if got, _ := changeLog(t, e, store.ChangeCursor{}, first); !slices.Equal(describe(got), []string{shared + " removed"}) {
		t.Errorf("scoped to the first: %v", describe(got))
	}
	// The last one gone: removed.
	apply(t, e, second, connector.Delete{ExternalID: "1"})
	expect(t, e, &end, "both deleted", shared+" removed")

	// A document that gains a url is still found by its id, as lookup
	// finds it: its old uri is not removed.
	apply(t, e, a.ID, doc("2", "Two", "two", acl.Public))
	two := model.DocumentID(a.ID, "2")
	expect(t, e, &end, "a document without a url", two+" "+version(t, e, two))
	apply(t, e, a.ID, linked("2", "Two", "two", "https://docs.example/two", acl.Public))
	expect(t, e, &end, "its new url", two+" "+version(t, e, two), "https://docs.example/two "+version(t, e, two))
}

// The write that first fills in a version hash logs a change only if a
// field readers see changed: the hash is new either way. An index-only
// document keeps no text, so a change of its text alone goes unseen then.
func changeLogFillsVersionHashes(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	put := func(d model.Document) {
		t.Helper()
		if err := e.Store.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d}}, e.Embedder.Model()); err != nil {
			t.Fatal(err)
		}
	}
	// As stored before version hashes: one with its text (full), one
	// without (index-only).
	full := model.Document{ID: model.DocumentID(src.ID, "full"), TenantID: Tenant, SourceID: src.ID, ExternalID: "full",
		Title: "Full", Body: "the text", UpdatedAt: 100, ContentHash: "h1", ACL: []string{acl.Public}}
	bare := full
	bare.ID, bare.ExternalID, bare.Title, bare.Body = model.DocumentID(src.ID, "bare"), "bare", "Bare", ""
	put(full)
	put(bare)
	var cur store.ChangeCursor
	expectAny(t, e, &cur, "stored without version hashes", full.ID+" "+model.Version("", full.ACL), bare.ID+" "+model.Version("", bare.ACL))

	// Indexed anew: a new content hash, the same fields; the hash filled
	// in. Nothing logged.
	full.ContentHash, full.VersionHash = "h2", "v-full"
	bare.ContentHash, bare.VersionHash = "h2", "v-bare"
	put(full)
	put(bare)
	expect(t, e, &cur, "version hashes filled in")

	// From then on, a new version hash is a change.
	full.ContentHash, full.VersionHash = "h3", "v-full-2"
	put(full)
	expect(t, e, &cur, "a new version hash", full.ID+" "+version(t, e, full.ID))

	// Filled in along with new text, or a new update time: logged.
	for _, tc := range []struct {
		name   string
		change func(*model.Document)
	}{
		{"new text", func(d *model.Document) { d.Body = "new text" }},
		{"a new title", func(d *model.Document) { d.Title = "Renamed" }},
		{"a new author", func(d *model.Document) { d.Author = "ann@example.com" }},
		{"a new update time", func(d *model.Document) { d.UpdatedAt = 200 }},
	} {
		d := full
		d.ExternalID = "legacy " + tc.name
		d.ID, d.VersionHash, d.ContentHash = model.DocumentID(src.ID, d.ExternalID), "", "h1"
		put(d)
		expect(t, e, &cur, tc.name+": stored", d.ID+" "+version(t, e, d.ID))
		tc.change(&d)
		d.VersionHash, d.ContentHash = "v", "h2"
		put(d)
		expect(t, e, &cur, tc.name+": filled in", d.ID+" "+version(t, e, d.ID))
	}
}
