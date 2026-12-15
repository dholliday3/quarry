package store_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/store"
)

// A changed QUARRY_ADMIN_TOKEN replaces the old one: importing a new
// secret under the same label revokes the token imported before, on both
// backends.
func TestImportTokenReplaces(t *testing.T) {
	t.Run("postgres", func(t *testing.T) { importReplaces(t, testenv.Engine(t).Store) })
	t.Run("sqlite", func(t *testing.T) {
		db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "q.db"), sqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.EnsureTenant(context.Background(), testenv.Tenant, "Test"); err != nil {
			t.Fatal(err)
		}
		importReplaces(t, db)
	})
}

func importReplaces(t *testing.T, s store.Backend) {
	ctx := context.Background()
	if err := s.EnsureTenant(ctx, "other", "Other"); err != nil {
		t.Fatal(err)
	}
	admin := model.Token{TenantID: testenv.Tenant, Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"}
	old, err := s.ImportToken(ctx, admin, "qry_first_admin_token_0123456789")
	if err != nil {
		t.Fatal(err)
	}
	if again, err := s.ImportToken(ctx, admin, "qry_first_admin_token_0123456789"); err != nil || again.ID != old.ID {
		t.Fatalf("reimporting the same secret: %+v %v", again, err)
	}
	// An admin token given the same label over the API goes too; a
	// service token with that label stays.
	_, made, err := s.CreateToken(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	_, other, err := s.CreateToken(ctx, model.Token{TenantID: testenv.Tenant, Kind: model.Service, Label: "QUARRY_ADMIN_TOKEN"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupToken(ctx, made); err != nil {
		t.Fatalf("creating a token revoked it: %v", err)
	}

	next, err := s.ImportToken(ctx, admin, "qry_second_admin_token_012345678")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupToken(ctx, "qry_first_admin_token_0123456789"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the old admin token still works: %v", err)
	}
	if _, err := s.LookupToken(ctx, made); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("an older admin token with the same label still works: %v", err)
	}
	if got, err := s.LookupToken(ctx, "qry_second_admin_token_012345678"); err != nil || got.ID != next.ID {
		t.Fatalf("the new admin token: %+v %v", got, err)
	}
	if _, err := s.LookupToken(ctx, other); err != nil {
		t.Fatalf("a service token with the same label was revoked: %v", err)
	}

	// A secret held by another tenant or kind is refused, not handed back.
	for _, tok := range []model.Token{
		{TenantID: "other", Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"},
		{TenantID: testenv.Tenant, Kind: model.Service},
	} {
		if got, err := s.ImportToken(ctx, tok, "qry_second_admin_token_012345678"); !errors.Is(err, store.ErrConflict) {
			t.Errorf("import as %s/%s: %+v %v, want a conflict", tok.TenantID, tok.Kind, got, err)
		}
	}
	// So is a revoked one: it would start a server whose admin token
	// does not work.
	if _, err := s.ImportToken(ctx, admin, "qry_first_admin_token_0123456789"); !errors.Is(err, store.ErrConflict) {
		t.Errorf("reimporting a revoked token: %v, want a conflict", err)
	}
	if got, err := s.LookupToken(ctx, "qry_second_admin_token_012345678"); err != nil || got.ID != next.ID {
		t.Fatalf("a refused import changed the current token: %+v %v", got, err)
	}
}

// Servers starting at once with different QUARRY_ADMIN_TOKEN values must
// leave exactly one admin token working, not one each.
func TestImportTokenConcurrent(t *testing.T) {
	t.Run("postgres", func(t *testing.T) { importConcurrent(t, testenv.Engine(t).Store) })
	t.Run("sqlite", func(t *testing.T) {
		db, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "q.db"), sqlite.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.EnsureTenant(context.Background(), testenv.Tenant, "Test"); err != nil {
			t.Fatal(err)
		}
		importConcurrent(t, db)
	})
}

func importConcurrent(t *testing.T, s store.Backend) {
	ctx := context.Background()
	admin := model.Token{TenantID: testenv.Tenant, Kind: model.Admin, Label: "QUARRY_ADMIN_TOKEN"}
	// Each round races fresh secrets; one round can miss the race, so
	// try several.
	for round := 0; round < 20; round++ {
		const n = 4
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, err := s.ImportToken(ctx, admin, fmt.Sprintf("qry_concurrent_admin_%02d_%d_0123456789", round, i))
				errs <- err
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		toks, err := s.ListTokens(ctx, testenv.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		live := 0
		for _, tok := range toks {
			if tok.Kind == model.Admin && tok.Label == admin.Label {
				live++
			}
		}
		if live != 1 {
			t.Fatalf("round %d: %d admin tokens with the label work, want 1", round, live)
		}
	}
}
