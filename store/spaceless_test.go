package store_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// Japanese passages a build without the grams column stored are found once
// the upgrade has run, and passages in other scripts are left alone.
func TestIndexSpacelessOnOlderPassages(t *testing.T) {
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, []connector.Event{
		connector.Upsert{Doc: connector.Document{ExternalID: "1", Title: "方針", Text: "年間プランの返金は三十日以内です。", ACL: []string{acl.Public}}},
		connector.Upsert{Doc: connector.Document{ExternalID: "2", Title: "Policy", Text: "Refunds – within 30 days, “naïve”.", ACL: []string{acl.Public}}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Pool.Exec(ctx, `UPDATE passages SET grams = ''; DELETE FROM quarry_meta`); err != nil {
		t.Fatal(err)
	}
	find := func() int {
		rs, err := e.Search(ctx, testenv.Tenant, acl.Anonymous(), engine.Request{Query: "返金", Mode: search.Keyword})
		if err != nil {
			t.Fatal(err)
		}
		return len(rs)
	}
	if n := find(); n != 0 {
		t.Fatalf("the test should start with nothing found, not %d", n)
	}
	if n, err := st.IndexSpaceless(ctx); err != nil || n != 1 {
		t.Fatalf("indexed %d, %v", n, err)
	}
	if n := find(); n != 1 {
		t.Errorf("found %d after the upgrade", n)
	}
	if n, err := st.IndexSpaceless(ctx); err != nil || n != 0 {
		t.Errorf("second run: %d %v", n, err)
	}
}

// The upgrade runs while permissions change, and neither stops the other.
func TestIndexSpacelessBesidePermissionChanges(t *testing.T) {
	e := testenv.Engine(t)
	st := e.Store.(*store.Store)
	ctx := context.Background()
	src := testenv.Source(t, e, "push", "wiki")
	var evs, acls []connector.Event
	for i := range 800 {
		id := fmt.Sprint(i)
		evs = append(evs, connector.Upsert{Doc: connector.Document{ExternalID: id, Title: "方針", Text: "返金は三十日以内です。" + id, ACL: []string{acl.Public}}})
		acls = append(acls, connector.SetACL{ExternalID: id, ACL: []string{acl.User("a@x.com")}})
	}
	if _, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, evs); err != nil {
		t.Fatal(err)
	}
	for round := range 4 {
		if _, err := st.Pool.Exec(ctx, `UPDATE passages SET grams = ''; DELETE FROM quarry_meta`); err != nil {
			t.Fatal(err)
		}
		for _, a := range acls {
			c := a.(connector.SetACL)
			c.ACL[0] = acl.User(fmt.Sprintf("a%d@x.com", round))
		}
		done := make(chan error, 1)
		go func() {
			_, err := e.Apply(ctx, store.Fence{}, testenv.Tenant, src.ID, acls)
			done <- err
		}()
		if n, err := st.IndexSpaceless(ctx); err != nil || n != 800 {
			t.Errorf("round %d: indexed %d, %v", round, n, err)
		}
		if err := <-done; err != nil {
			t.Errorf("round %d: permission changes: %v", round, err)
		}
	}
}
