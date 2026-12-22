package store_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

func document(src, ext string) model.Document {
	return model.Document{ID: model.DocumentID(src, ext), TenantID: testenv.Tenant, SourceID: src, ExternalID: ext,
		Title: ext, ContentHash: "h", ACL: []string{acl.Public}}
}

// An id too long for the documents_source index fails with Postgres's
// program limit error, which is the document's fault, not the run's.
func TestKeyTooLongIsADataError(t *testing.T) {
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	src := testenv.Source(t, e, "push", "s")
	b := make([]byte, 3000)
	rand.Read(b) // random, so Postgres cannot compress it to fit
	err := st.PutDocuments(context.Background(), store.Fence{}, []store.DocumentWrite{{Doc: document(src.ID, hex.EncodeToString(b))}}, "m")
	if err == nil || !store.IsDataError(err) {
		t.Fatalf("got %v, want a data error", err)
	}
}

// Writers that touch the same documents lock them in one order, whatever
// order they are given in, so they wait for each other rather than
// deadlock: a deadlock fails a sync, or stops the upgrade's rewrite.
func TestWritersDoNotDeadlock(t *testing.T) {
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "s")
	var docs []store.DocumentWrite
	var exts []string
	for i := range 60 {
		ext := fmt.Sprintf("%03d", i)
		exts = append(exts, ext)
		docs = append(docs, store.DocumentWrite{Doc: document(src.ID, ext), Passages: []model.Passage{{Text: "text " + ext}}})
	}
	reversed := slices.Clone(docs)
	slices.Reverse(reversed)
	rewrite := make([]store.DocumentWrite, len(docs))
	for i, w := range docs {
		w.Expect = &store.DocState{ContentHash: "h", ACL: []string{acl.Public}}
		rewrite[i] = w
	}
	for round := range 20 {
		if err := st.PutDocuments(ctx, store.Fence{}, docs, "m"); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		errs := make([]error, 4)
		for i, fn := range []func() error{
			func() error { return st.PutDocuments(ctx, store.Fence{}, docs, "m") },
			func() error { return st.PutDocuments(ctx, store.Fence{}, reversed, "m") },
			func() error { return st.PutDocuments(ctx, store.Fence{}, rewrite, "m") },
			func() error {
				// Its scan meets the documents in the order of their
				// external ids, not of their ids.
				_, err := st.Retain(ctx, store.Fence{}, testenv.Tenant, src.ID, exts[:len(exts)/2], "", "")
				return err
			},
		} {
			wg.Add(1)
			go func() { defer wg.Done(); errs[i] = fn() }()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
	}
}
