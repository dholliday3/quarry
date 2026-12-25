package storetest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

var tokenTests = []test{
	{"TokensExpire", tokensExpire},
	{"UnknownACLEntriesLetNobodyInAndSaySo", unknownACLEntries},
}

func tokensExpire(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	soon := time.Now().Add(300 * time.Millisecond).UTC().Truncate(time.Millisecond)
	for name, make := range map[string]func(model.Token) (string, error){
		"created": func(tok model.Token) (string, error) {
			_, secret, err := e.Store.CreateToken(ctx, tok)
			return secret, err
		},
		"imported": func(tok model.Token) (string, error) {
			_, err := e.Store.ImportToken(ctx, tok, "qry_imported_secret_for_a_test")
			return "qry_imported_secret_for_a_test", err
		},
	} {
		tok := model.Token{TenantID: Tenant, Kind: model.Service, Label: name, ExpiresAt: &soon}
		secret, err := make(tok)
		if err != nil {
			t.Fatal(err)
		}
		got, err := e.Store.LookupToken(ctx, secret)
		if err != nil || got.ExpiresAt == nil || !got.ExpiresAt.Equal(soon) {
			t.Fatalf("%s: before it expires: %+v %v", name, got, err)
		}
	}
	_, never, err := e.Store.CreateToken(ctx, model.Token{TenantID: Tenant, Kind: model.Service})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Store.ImportToken(ctx, model.Token{TenantID: Tenant, Kind: model.Service, Label: "lasting"}, "qry_imported_secret_for_a_test"); !errors.Is(err, store.ErrConflict) {
		t.Errorf("importing the secret of a token that will expire, to last: %v", err)
	}
	time.Sleep(time.Until(soon) + 50*time.Millisecond)
	if got, err := e.Store.LookupToken(ctx, "qry_imported_secret_for_a_test"); !errors.Is(err, store.ErrExpired) || got.ID != "" {
		t.Errorf("after it expired: %+v %v", got, err)
	}
	if _, err := e.Store.ImportToken(ctx, model.Token{TenantID: Tenant, Kind: model.Service, Label: "again"}, "qry_imported_secret_for_a_test"); !errors.Is(err, store.ErrConflict) {
		t.Errorf("importing an expired secret again: %v", err)
	}
	if got, err := e.Store.LookupToken(ctx, never); err != nil || got.ExpiresAt != nil {
		t.Errorf("a token with no end: %+v %v", got, err)
	}
	// Expired tokens stay in the list, so an admin sees why one stopped.
	toks, err := e.Store.ListTokens(ctx, Tenant)
	expired := 0
	for _, tok := range toks {
		if tok.Expired(time.Now()) {
			expired++
		}
	}
	if err != nil || expired != 2 {
		t.Errorf("listed %d expired tokens in %+v, %v", expired, toks, err)
	}
}

func unknownACLEntries(t *testing.T, e *engine.Engine) {
	ctx := context.Background()
	src := source(t, e, "docs")
	st, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{
		doc("1", "Parking", "north garage", "Public"),
		doc("2", "Garage", "south garage", "Public", "ana@x.com", "USER:bob@x.com", acl.User("eve@x.com")),
		doc("3", "Lot", "east garage", acl.Public),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Warnings) != 3 || !strings.Contains(st.Warnings[0], `did you mean "public"?`) || !strings.Contains(st.Warnings[1], `"ana@x.com" lets nobody in: an email address needs "user:"`) ||
		!strings.Contains(st.Warnings[2], "lower case") {
		t.Errorf("warnings: %q", st.Warnings)
	}
	q := engine.Request{Query: "garage", Mode: search.Keyword}
	for who, want := range map[string]int{"": 1, "ana@x.com": 1, "bob@x.com": 1, "eve@x.com": 2} {
		if got := titles(t, e, who, q); len(got) != want {
			t.Errorf("%q finds %v, want %d", who, got, want)
		}
	}
	// Entries are judged as they are stored, without NULs.
	if st, err := e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{doc("4", "Deck", "roof", "pub\x00lic")}); err != nil || len(st.Warnings) != 0 {
		t.Errorf("public with a NUL: %+v %v", st, err)
	}
	// An ACL change to a misspelt entry takes effect at once: nobody new gets
	// in, and those who could read no longer can.
	st, err = e.Apply(ctx, store.Fence{}, Tenant, src.ID, []connector.Event{connector.SetACL{ExternalID: "3", ACL: []string{"PUBLIC"}}})
	if err != nil || len(st.Warnings) != 1 {
		t.Errorf("a misspelt change: %+v %v", st, err)
	}
	if got := titles(t, e, "", q); len(got) != 0 {
		t.Errorf("after it anyone finds %v", got)
	}
}
