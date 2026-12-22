package secrets_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/sqlite"
)

const key = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

// A stored secret opens only under the key, tenant and name it was stored
// with, so rows copied between tenants or names in the database reveal
// nothing.
func TestSecretsOpenOnlyWhereTheyWereStored(t *testing.T) {
	ctx := context.Background()
	db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "q.db"), sqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tenant := range []string{"a", "b"} {
		if err := db.EnsureTenant(ctx, tenant, tenant); err != nil {
			t.Fatal(err)
		}
	}
	s, err := secrets.New(db, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "a", "token", "hush"); err != nil {
		t.Fatal(err)
	}
	if v, err := s.Get(ctx, "a", "token"); err != nil || v != "hush" {
		t.Fatalf("%q %v", v, err)
	}
	nonce, sealed, err := db.GetSecret(ctx, "a", "token")
	if err != nil || strings.Contains(string(sealed), "hush") {
		t.Fatalf("stored %q %v", sealed, err)
	}
	for _, to := range [][2]string{{"b", "token"}, {"a", "other"}} {
		if err := db.PutSecret(ctx, to[0], to[1], nonce, sealed); err != nil {
			t.Fatal(err)
		}
		if v, err := s.Get(ctx, to[0], to[1]); err == nil {
			t.Errorf("copied to %v it opens as %q", to, v)
		}
	}
	other, err := secrets.New(db, strings.Repeat("ff", 32))
	if err != nil {
		t.Fatal(err)
	}
	if v, err := other.Get(ctx, "a", "token"); err == nil {
		t.Errorf("another master key opens it as %q", v)
	}
}

// A config reads the environment only through the prefix kept for it.
func TestEnvReferencesNeedThePrefix(t *testing.T) {
	t.Setenv("QUARRY_SOURCE_TOKEN", "ok")
	t.Setenv("QUARRY_MASTER_KEY", key)
	s, err := secrets.New(nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Resolve(context.Background(), "a", json.RawMessage(`{"t":["env:QUARRY_SOURCE_TOKEN"]}`)); err != nil || string(got) != `{"t":["ok"]}` {
		t.Errorf("%s %v", got, err)
	}
	if got, err := s.Resolve(context.Background(), "a", json.RawMessage(`{"t":"env:QUARRY_MASTER_KEY"}`)); err == nil {
		t.Errorf("read the server's own settings: %s", got)
	}
}
