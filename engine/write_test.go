package engine_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// failingWrites is a store whose document writes all fail with err.
type failingWrites struct {
	*store.Store
	err error
}

func (f failingWrites) PutDocuments(context.Context, store.Fence, []store.DocumentWrite, string) error {
	return f.err
}

func (f failingWrites) PutDocument(context.Context, store.Fence, model.Document, []model.Passage, string) error {
	return f.err
}

// Only a write refused for what the document holds removes the document;
// a deadlock, a serialization failure or a timeout fails the run, which is
// retried, and the stored copy stays.
func TestOnlyDataErrorsRemoveADocument(t *testing.T) {
	cases := []struct {
		err     error
		removed bool
	}{
		{&pgconn.PgError{Code: "40P01"}, false}, // deadlock
		{&pgconn.PgError{Code: "40001"}, false}, // serialization failure
		{&pgconn.PgError{Code: "57014"}, false}, // statement timeout
		{fmt.Errorf("write passages: %w", context.DeadlineExceeded), false},
		{errors.New("connection reset by peer"), false},
		{&pgconn.PgError{Code: "22021"}, true}, // invalid byte sequence
		{fmt.Errorf("write passages: %w", &pgconn.PgError{Code: "23505"}), true},
		{fmt.Errorf("%w: constraint", store.ErrInvalidData), true},
	}
	for _, tc := range cases {
		t.Run(tc.err.Error(), func(t *testing.T) {
			e := testenv.Engine(t)
			ctx := context.Background()
			src := testenv.Source(t, e, "push", "docs")
			apply(t, e, src.ID, doc("1", "Plan", "first version", acl.Public))
			real := e.Store.(*store.Store)
			e.Store = failingWrites{real, tc.err}
			st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{doc("1", "Plan", "second version", acl.Public)})
			if tc.removed && (err != nil || st.Failed != 1) {
				t.Fatalf("a data error should skip the document: %+v %v", st, err)
			}
			if !tc.removed && (err == nil || st.Failed != 0) {
				t.Fatalf("a temporary error should fail the run: %+v %v", st, err)
			}
			docs, err := real.Documents(ctx, testenv.Tenant, []string{model.DocumentID(src.ID, "1")}, false)
			if err != nil {
				t.Fatal(err)
			}
			if kept := len(docs) == 1; kept == tc.removed {
				t.Fatalf("stored copy kept: %v", kept)
			}
		})
	}
}

// Postgres refuses invalid UTF-8 and NUL in any text column, so every
// field is cleaned, not only the body.
func TestInvalidUTF8IsCleanedInEveryField(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "docs")
	st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{connector.Upsert{Doc: connector.Document{
		ExternalID: "1", Title: "Bad\xff ti\x00tle", Text: "travel", URL: "https://x\xfe/\x00", Author: "an\xffa\x00",
		ACL: []string{acl.Public, "group:docs:te\xffam\x00"},
	}}})
	if err != nil || st.Upserted != 1 || st.Failed != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	docs, err := e.Store.Documents(ctx, testenv.Tenant, []string{model.DocumentID(src.ID, "1")}, false)
	if err != nil || len(docs) != 1 {
		t.Fatalf("%v %v", docs, err)
	}
	for _, d := range docs {
		for _, f := range append([]string{d.Title, d.URL, d.Author}, d.ACL...) {
			if !utf8.ValidString(f) || strings.ContainsRune(f, 0) {
				t.Errorf("stored %q", f)
			}
		}
	}
}

// statesThenDelete deletes a document right after its state is read, as a
// concurrent delete would.
type statesThenDelete struct {
	store.Backend
	tenant, source, external string
}

func (s statesThenDelete) DocStates(ctx context.Context, ids []string) (map[string]store.DocState, error) {
	st, err := s.Backend.DocStates(ctx, ids)
	if err == nil {
		_, err = s.Backend.DeleteDocuments(ctx, store.Fence{}, s.tenant, s.source, []string{s.external})
	}
	return st, err
}

// batchingStatesThenDelete is the same with the store's batch writes.
type batchingStatesThenDelete struct {
	statesThenDelete
	*store.Store
}

func (b batchingStatesThenDelete) DocStates(ctx context.Context, ids []string) (map[string]store.DocState, error) {
	return b.statesThenDelete.DocStates(ctx, ids)
}

// A document deleted between reading its state and changing its ACL is
// skipped: the delete is the newer change, and the run goes on.
func TestACLChangeOfADeletedDocumentIsSkipped(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprintf("batch=%v", batch), func(t *testing.T) {
			e := testenv.Engine(t)
			ctx := context.Background()
			src := testenv.Source(t, e, "push", "docs")
			apply(t, e, src.ID, doc("1", "Plan", "plan", acl.Public), doc("2", "Notes", "notes", acl.Public))
			real := e.Store.(*store.Store)
			racing := statesThenDelete{Backend: real, tenant: testenv.Tenant, source: src.ID, external: "1"}
			e.Store = racing
			if batch {
				e.Store = batchingStatesThenDelete{racing, real}
			}
			st, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
				doc("1", "Plan", "plan", "user:ana@example.com"), doc("2", "Notes", "notes", "user:ana@example.com"),
			})
			if err != nil || st.Upserted != 1 {
				t.Fatalf("%+v %v", st, err)
			}
			docs, _ := real.Documents(ctx, testenv.Tenant, []string{model.DocumentID(src.ID, "1"), model.DocumentID(src.ID, "2")}, false)
			if _, ok := docs[model.DocumentID(src.ID, "1")]; ok || len(docs) != 1 || docs[model.DocumentID(src.ID, "2")].ACL[0] != "user:ana@example.com" {
				t.Fatalf("stored %+v", docs)
			}
		})
	}
}

// badEmbedder returns what a broken embeddings endpoint might.
type badEmbedder struct {
	embed.Hash
	fewer, mixed bool
}

func (b badEmbedder) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	v, err := b.Hash.EmbedPassages(ctx, texts)
	switch {
	case b.fewer:
		v = v[:len(v)-1]
	case b.mixed:
		v[len(v)-1] = append(v[len(v)-1], 1)
	}
	return v, err
}

// An embedder that returns the wrong number of vectors, or vectors of
// different sizes, fails the write instead of crashing or mispairing.
func TestEmbedderMistakesAreErrors(t *testing.T) {
	for _, b := range []badEmbedder{{fewer: true}, {mixed: true}} {
		e := testenv.Engine(t)
		b.Hash = embed.Hash{Dims: 64}
		e.Embedder = b
		src := testenv.Source(t, e, "push", "docs")
		_, err := e.Apply(context.Background(), store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
			doc("1", "One", "first", acl.Public), doc("2", "Two", "second", acl.Public),
		})
		if err == nil || !strings.Contains(err.Error(), "embed") {
			t.Errorf("%+v: got %v", b, err)
		}
	}
}

// conflictingRewrites is a store whose conditional writes first lose to a
// concurrent write, as a deadlock with a sync would, the given number of
// times.
type conflictingRewrites struct {
	*store.Store
	left *int
}

func (c conflictingRewrites) PutDocuments(ctx context.Context, f store.Fence, docs []store.DocumentWrite, embedModel string) error {
	if len(docs) > 0 && docs[0].Expect != nil && *c.left > 0 {
		*c.left--
		return fmt.Errorf("write passages: %w", &pgconn.PgError{Code: "40P01"})
	}
	return c.Store.PutDocuments(ctx, f, docs, embedModel)
}

// A rewrite that deadlocks with a sync is tried again, so the upgrade
// finishes instead of stopping until the next start.
func TestUpgradeRetriesARewriteThatLostToASync(t *testing.T) {
	e := testenv.Engine(t)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	apply(t, e, src.ID, doc("1", "Parking", "north garage", acl.Public))
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatal(err)
	}
	left := 2
	e.Store = conflictingRewrites{e.Store.(*store.Store), &left}
	e.Embedder = renamed{e.Embedder, "hash-next"}
	if err := e.Upgrade(ctx, testenv.Tenant); err != nil {
		t.Fatalf("the upgrade gave up: %v", err)
	}
	if left != 0 {
		t.Fatalf("%d conflicts left", left)
	}
	if rs := vectorFind(t, e, "north garage"); titles(rs) != "Parking" {
		t.Fatalf("after the upgrade vector search finds %q", titles(rs))
	}
}

// An ACL Postgres cannot index (a token past 8 KB) removes its document,
// however it arrives: it neither stalls the run nor leaves the document
// open to those it was open to before.
func TestAnACLThatCannotBeStoredRemovesTheDocument(t *testing.T) {
	noise := make([]byte, 9000)
	for i, r := 0, rand.New(rand.NewPCG(1, 1)); i < len(noise); i++ {
		noise[i] = byte('!' + r.IntN(90)) // does not compress
	}
	huge := "group:docs:" + string(noise)
	for name, change := range map[string]connector.Event{
		"with new text": doc("1", "Plan", "second draft", huge),
		"alone":         doc("1", "Plan", "plan", huge),
		"SetACL":        connector.SetACL{ExternalID: "1", ACL: []string{huge}},
	} {
		t.Run(name, func(t *testing.T) {
			e := testenv.Engine(t)
			src := testenv.Source(t, e, "push", "docs")
			apply(t, e, src.ID, doc("1", "Plan", "plan", acl.Public), doc("2", "Notes", "notes", acl.Public), doc("3", "Old", "old", acl.Public))
			st := apply(t, e, src.ID, change, connector.SetACL{ExternalID: "2", ACL: []string{"user:ana@example.com"}}, connector.Delete{ExternalID: "3"})
			if st.Failed != 1 || st.Deleted != 1 {
				t.Errorf("%+v", st)
			}
			two := model.DocumentID(src.ID, "2")
			docs, err := e.Store.Documents(context.Background(), testenv.Tenant, []string{model.DocumentID(src.ID, "1"), two, model.DocumentID(src.ID, "3")}, false)
			if err != nil || len(docs) != 1 || docs[two].ACL[0] != "user:ana@example.com" {
				t.Errorf("stored %+v %v", docs, err)
			}
		})
	}
}
