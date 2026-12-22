package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/chunk"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
)

const tenant = "default"

var emb = embed.Hash{Dims: 64}

func open(t testing.TB) *sqlite.DB {
	t.Helper()
	return openAt(t, filepath.Join(t.TempDir(), "quarry.db"))
}

func openAt(t testing.TB, path string) *sqlite.DB {
	t.Helper()
	db, err := sqlite.Open(context.Background(), path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.EnsureTenant(context.Background(), tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	return db
}

func source(t testing.TB, db *sqlite.DB, name string) model.Source {
	t.Helper()
	src, err := db.CreateSource(context.Background(), model.Source{TenantID: tenant, Kind: "push", Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// put writes a document the way the engine does: chunked, embedded.
func put(t testing.TB, db *sqlite.DB, f store.Fence, sourceID, extID, title, text string, tokens ...string) string {
	t.Helper()
	d := model.Document{ID: model.DocumentID(sourceID, extID), TenantID: tenant, SourceID: sourceID, ExternalID: extID,
		Title: title, ACL: acl.Normalize(tokens), Body: text, ContentHash: title + text}
	var ps []model.Passage
	for _, c := range chunk.Text(title + "\n\n" + text) {
		ps = append(ps, model.Passage{Text: c, Embedding: emb.One(c)})
	}
	if err := db.PutDocuments(context.Background(), f, []store.DocumentWrite{{Doc: d, Passages: ps}}, emb.Model()); err != nil {
		t.Fatal(err)
	}
	return d.ID
}

func find(t testing.TB, db *sqlite.DB, mode search.Mode, text string, tokens []string, sources ...string) []string {
	t.Helper()
	hits, err := db.Search(context.Background(), search.Query{TenantID: tenant, Text: text, Vector: emb.One(text), Model: emb.Model(),
		Tokens: tokens, SourceIDs: sources, Limit: 20, Mode: mode})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := db.Documents(context.Background(), tenant, docIDs(hits), false)
	if err != nil {
		t.Fatal(err)
	}
	var titles []string
	seen := map[string]bool{}
	for _, h := range hits {
		if !seen[h.DocumentID] {
			seen[h.DocumentID] = true
			titles = append(titles, docs[h.DocumentID].Title)
		}
	}
	sort.Strings(titles)
	return titles
}

func docIDs(hits []search.Hit) []string {
	var ids []string
	for _, h := range hits {
		ids = append(ids, h.DocumentID)
	}
	return ids
}

var modes = []search.Mode{search.Hybrid, search.Keyword, search.Vector}

func principal(email string) []string {
	if email == "" {
		return acl.Anonymous().Tokens
	}
	return acl.ForEmail(email).Tokens
}

func TestDeletesLeaveNoTrace(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	a, b := source(t, db, "a"), source(t, db, "b")
	put(t, db, store.Fence{}, a.ID, "1", "Alpha one", "zebra", acl.Public)
	put(t, db, store.Fence{}, a.ID, "2", "Alpha two", "zebra", acl.Public)
	put(t, db, store.Fence{}, a.ID, "3", "Alpha three", "zebra", acl.Public)
	put(t, db, store.Fence{}, b.ID, "1", "Beta one", "zebra", acl.Public)
	pub := principal("")

	if n, err := db.DeleteDocuments(ctx, store.Fence{}, tenant, a.ID, []string{"1", "missing"}); err != nil || n != 1 {
		t.Fatalf("delete: %d %v", n, err)
	}
	if n, err := db.Retain(ctx, store.Fence{}, tenant, a.ID, []string{"3"}, "", ""); err != nil || n != 1 {
		t.Fatalf("retain: %d %v", n, err)
	}
	for _, mode := range modes {
		if got := find(t, db, mode, "zebra", pub); !slices.Equal(got, []string{"Alpha three", "Beta one"}) {
			t.Errorf("%s after delete and retain: %v", mode, got)
		}
	}
	if err := db.DeleteSource(ctx, tenant, a.ID); err != nil {
		t.Fatal(err)
	}
	for _, mode := range modes {
		if got := find(t, db, mode, "zebra", pub); !slices.Equal(got, []string{"Beta one"}) {
			t.Errorf("%s after deleting the source: %v", mode, got)
		}
	}
	st, err := db.Stats(ctx)
	if err != nil || st.Documents != 1 || st.Passages != 1 || st.VectorsLoaded != 1 {
		t.Fatalf("stats %+v %v", st, err)
	}
	// The FTS index must hold exactly the live passages.
	if err := db.CheckIndex(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReopenLoadsVectorsFromTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	ctx := context.Background()
	db, err := sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	db.EnsureTenant(ctx, tenant, "T")
	src, _ := db.CreateSource(ctx, model.Source{TenantID: tenant, Kind: "push", Name: "s"})
	put(t, db, store.Fence{}, src.ID, "1", "Persisted", "narwhal tusks", acl.Public)
	put(t, db, store.Fence{}, src.ID, "2", "Hidden", "narwhal tusks", "user:ana@example.com")
	if _, err := sqlite.Open(ctx, path, sqlite.Options{}); err == nil {
		t.Fatal("a second open of the same file should fail while the first holds it")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openAt(t, path)
	if got := find(t, db, search.Vector, "narwhal tusks", principal("")); !slices.Equal(got, []string{"Persisted"}) {
		t.Fatalf("after reopening: %v", got)
	}
}

// When the best keyword matches are all hidden from the caller, the search
// must rank deeper rather than come back short.
func TestKeywordRanksDeeperPastHiddenMatches(t *testing.T) {
	db := open(t)
	src := source(t, db, "s")
	for i := range 400 {
		put(t, db, store.Fence{}, src.ID, fmt.Sprint("h", i), "Quokka quokka", "quokka quokka quokka", "user:ana@example.com")
	}
	put(t, db, store.Fence{}, src.ID, "p", "Wildlife list", "a single quokka among many other animals listed here", acl.Public)
	hits, err := db.Search(context.Background(), search.Query{TenantID: tenant, Text: "quokka", Tokens: principal("bob@example.com"), Limit: 5, Mode: search.Keyword})
	if err != nil || len(hits) != 1 {
		t.Fatalf("bob should find the one public match: %v %v", hits, err)
	}
}

func TestDecomposedQueryMatches(t *testing.T) {
	db := open(t)
	src := source(t, db, "s")
	put(t, db, store.Fence{}, src.ID, "1", "CV", "my résumé and a naïve plan", acl.Public)
	for _, q := range []string{"résumé", "résumé", "naïve"} {
		if got := find(t, db, search.Keyword, q, principal("")); !slices.Equal(got, []string{"CV"}) {
			t.Errorf("%q: %v", q, got)
		}
	}
}

// The vector path checks permissions against the file, so a change the
// in-memory copy has not seen yet still hides the document. The change is
// made behind the DB's back to stand for that moment.
func TestVectorSearchRechecksPermissionsInTheFile(t *testing.T) {
	for _, full := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "q.db")
		db, err := sqlite.Open(context.Background(), path, sqlite.Options{FullPrecision: full})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.EnsureTenant(context.Background(), tenant, "T")
		src := source(t, db, "s")
		id := put(t, db, store.Fence{}, src.ID, "1", "Plan", "merger plan", acl.Public)
		raw, err := sql.Open("sqlite", "file:"+path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := raw.Exec(`DELETE FROM document_acl WHERE document_id = ?`, id); err != nil {
			t.Fatal(err)
		}
		raw.Close()
		if got := find(t, db, search.Vector, "merger plan", principal("bob@example.com")); len(got) != 0 {
			t.Errorf("full precision %v: found %v after the file revoked it", full, got)
		}
	}
}

func TestDeleteSourceDropsEveryVector(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	db.EnsureTenant(ctx, "other", "O")
	src := source(t, db, "s")
	// A document written under another tenant than its source's.
	d := model.Document{ID: "odd", TenantID: "other", SourceID: src.ID, ExternalID: "odd", Title: "Odd", ACL: []string{acl.Public}, ContentHash: "h"}
	if err := db.PutDocuments(ctx, store.Fence{}, []store.DocumentWrite{{Doc: d, Passages: []model.Passage{{Text: "odd", Embedding: emb.One("odd")}}}}, emb.Model()); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteSource(ctx, tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckIndex(ctx); err != nil {
		t.Fatal(err)
	}
}

// Words in most passages are dropped from the query, but a query made only
// of them, or of them and a word found nowhere, still finds something.
func TestCommonWordsArePrunedNotLost(t *testing.T) {
	db := open(t)
	src := source(t, db, "s")
	var docs []store.DocumentWrite
	for i := range 1100 {
		id := fmt.Sprint(i)
		docs = append(docs, store.DocumentWrite{Doc: model.Document{ID: id, TenantID: tenant, SourceID: src.ID, ExternalID: id,
			Title: "Note " + id, ACL: []string{acl.Public}, ContentHash: "h"}, Passages: []model.Passage{{Text: "the team and the plan"}}})
	}
	if err := db.PutDocuments(context.Background(), store.Fence{}, docs, emb.Model()); err != nil {
		t.Fatal(err)
	}
	put(t, db, store.Fence{}, src.ID, "x", "Pelican", "the team saw a pelican", acl.Public)
	if got := find(t, db, search.Keyword, "the pelican", principal("")); !slices.Equal(got, []string{"Pelican"}) {
		t.Fatalf("the common word should be dropped for the rare one: %v", got)
	}
	for _, q := range []string{"the team", "zebra team"} {
		if got := find(t, db, search.Keyword, q, principal("")); len(got) == 0 {
			t.Errorf("%q found nothing", q)
		}
	}
}

// In a small file every word may be in an eighth of the passages; none is
// dropped.
func TestSmallFilesMatchEveryWord(t *testing.T) {
	db := open(t)
	src := source(t, db, "s")
	for _, title := range []string{"parental leave policy", "expenses policy", "laptop setup", "office map", "security handbook"} {
		put(t, db, store.Fence{}, src.ID, title, title, title, acl.Public)
	}
	if got := find(t, db, search.Keyword, "maternity leave", principal("")); !slices.Equal(got, []string{"parental leave policy"}) {
		t.Errorf("maternity leave: %v", got)
	}
	if got := find(t, db, search.Keyword, "leave policy", principal("")); len(got) != 2 {
		t.Errorf("leave policy: %v", got)
	}
}

func TestSchemaOneGainsTokenSources(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	db, err := sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureTenant(ctx, "t1", "T"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ImportToken(ctx, model.Token{TenantID: "t1", Kind: model.Service}, "qry_old"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	// Make the file look like schema 1, from before token scopes.
	raw, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`ALTER TABLE tokens DROP COLUMN sources; PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	// An open that added the column but stopped before recording version 2
	// is finished by the next one.
	defer func() {
		raw, _ := sql.Open("sqlite", "file:"+path)
		raw.Exec(`PRAGMA user_version = 1`)
		raw.Close()
		db, err := sqlite.Open(ctx, path, sqlite.Options{})
		if err != nil {
			t.Fatalf("reopening at version 1 with the column present: %v", err)
		}
		db.Close()
	}()
	db, err = sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	old, err := db.LookupToken(ctx, "qry_old")
	if err != nil || len(old.Sources) != 0 {
		t.Fatalf("old token: %v %v", old, err)
	}
	if _, err := db.ImportToken(ctx, model.Token{TenantID: "t1", Kind: model.Service, Sources: []string{"src_a"}}, "qry_new"); err != nil {
		t.Fatal(err)
	}
	got, err := db.LookupToken(ctx, "qry_new")
	if err != nil || !slices.Equal(got.Sources, []string{"src_a"}) {
		t.Fatalf("new token: %v %v", got, err)
	}
}

func TestLargeDeletesGoInChunks(t *testing.T) {
	sqlite.SetDeleteChunk(t, 3)
	db := open(t)
	ctx := context.Background()
	src, keep := source(t, db, "s"), source(t, db, "keep")
	for i := range 7 {
		put(t, db, store.Fence{}, src.ID, fmt.Sprint(i), fmt.Sprint("Note ", i), "a long note about the merger plan, said twice: a long note about the merger plan", acl.Public)
	}
	put(t, db, store.Fence{}, keep.ID, "k", "Kept", "the merger plan stays", acl.Public)
	if err := db.DeleteSource(ctx, tenant, src.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckIndex(ctx); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []search.Mode{search.Keyword, search.Vector} {
		if got := find(t, db, mode, "merger plan", principal("")); !slices.Equal(got, []string{"Kept"}) {
			t.Errorf("mode %v after deleting a source: %v", mode, got)
		}
	}
	if err := db.DeleteSource(ctx, tenant, src.ID); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("deleting it again: %v", err)
	}

	now := time.Now()
	var entries []store.SearchEntry
	for i := range 10 {
		entries = append(entries, store.SearchEntry{At: now.Add(-time.Duration(48+i) * time.Hour), Query: "old"})
	}
	entries = append(entries, store.SearchEntry{At: now, Query: "new"}, store.SearchEntry{At: now, Query: "new"})
	if err := db.LogSearches(ctx, tenant, entries); err != nil {
		t.Fatal(err)
	}
	if n, err := db.PruneSearchLog(ctx, now.Add(-24*time.Hour)); err != nil || n != 10 {
		t.Fatalf("pruned %d, %v; want 10", n, err)
	}
	if left, err := db.SearchLog(ctx, tenant, time.Time{}, 100); err != nil || len(left) != 2 {
		t.Fatalf("left %d, %v; want 2", len(left), err)
	}
}

func TestWritesGiveUpWithTheirContext(t *testing.T) {
	db := open(t)
	release := db.HoldWriter()
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := db.EnsureTenant(ctx, "t2", "T"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a write waiting for the writer: %v, want the context's deadline", err)
	}
}

func TestReopenFreesSyncLeases(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "q.db")
	db, err := sqlite.Open(ctx, path, sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	db.EnsureTenant(ctx, tenant, "T")
	src, err := db.CreateSource(ctx, model.Source{TenantID: tenant, Kind: "files", Name: "s"})
	if err != nil {
		t.Fatal(err)
	}
	good, _, err := db.BeginSync(ctx, src.ID, "gone", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.EndSync(ctx, good, nil); err != nil {
		t.Fatal(err)
	}
	old, _, err := db.BeginSync(ctx, src.ID, "gone", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	db.Close() // as if the process stopped mid-run
	db = openAt(t, path)
	if due, err := db.DueSources(ctx, time.Hour); err != nil || len(due) != 1 {
		t.Fatalf("the run cut short should be due again: %v %v", due, err)
	}
	f, _, err := db.BeginSync(ctx, src.ID, "new", time.Hour)
	if err != nil {
		t.Fatalf("a lease from a stopped process should be free on open: %v", err)
	}
	if f.Run == old.Run {
		t.Fatal("the new run must have a new fence")
	}
	if err := db.SaveCursor(ctx, old, "x"); !errors.Is(err, store.ErrFenced) {
		t.Fatalf("the old run's fence: %v", err)
	}
}

// A write that breaks a constraint is the document's fault, which the
// engine skips; store.IsDataError must say so for SQLite as for Postgres.
func TestConstraintFailuresAreDataErrors(t *testing.T) {
	db := open(t)
	d := model.Document{ID: "doc_x", TenantID: tenant, SourceID: "no-such-source", ExternalID: "x", Title: "X", ACL: []string{acl.Public}}
	err := db.PutDocuments(context.Background(), store.Fence{}, []store.DocumentWrite{{Doc: d}}, emb.Model())
	if err == nil || !store.IsDataError(err) {
		t.Fatalf("got %v, want a data error", err)
	}
}

// A value longer than SQLite will store (SQLITE_TOOBIG) is the document's
// fault too, as Postgres's program limits are.
func TestTooBigIsADataError(t *testing.T) {
	db := open(t)
	src := source(t, db, "s")
	db.LimitLength(t, 4096)
	d := model.Document{ID: model.DocumentID(src.ID, "x"), TenantID: tenant, SourceID: src.ID, ExternalID: "x", Title: "X",
		ACL: []string{acl.Public}, Body: strings.Repeat("x", 8192)}
	err := db.PutDocuments(context.Background(), store.Fence{}, []store.DocumentWrite{{Doc: d}}, emb.Model())
	if err == nil || !store.IsDataError(err) {
		t.Fatalf("got %v, want a data error", err)
	}
}

// OtherModels tells the upgrade whether passages of another embedding
// model are stored, when its marker does not say.
func TestOtherModels(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	src := source(t, db, "s")
	put(t, db, store.Fence{}, src.ID, "1", "One", "text", acl.Public)
	for model, want := range map[string]bool{emb.Model(): false, "another-model": true} {
		if other, err := db.OtherModels(ctx, tenant, model); err != nil || other != want {
			t.Errorf("OtherModels(%q) = %v, %v; want %v", model, other, err, want)
		}
	}
	if other, err := db.OtherModels(ctx, "another-tenant", "another-model"); err != nil || other {
		t.Errorf("another tenant: %v, %v", other, err)
	}
}
