// Package testdb gives each test its own Postgres schema. Set
// QUARRY_TEST_DATABASE_URL to run database tests; without it they skip,
// except in CI, where they fail.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Lock matches the store's migration lock, so creating extensions here
// never races a migration.
const lock = 0x5175617272790001

// URL returns a database URL whose search_path is a fresh schema, dropped
// when the test ends.
func URL(t testing.TB) string {
	t.Helper()
	base := os.Getenv("QUARRY_TEST_DATABASE_URL")
	if base == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("QUARRY_TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("set QUARRY_TEST_DATABASE_URL to run database tests")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	defer conn.Close(ctx)
	b := make([]byte, 6)
	rand.Read(b)
	schema := "t_" + hex.EncodeToString(b)
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, lock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS vector SCHEMA public`); err != nil {
			return err
		}
		var pgSearch bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'pg_search')`).Scan(&pgSearch); err != nil {
			return err
		}
		if pgSearch {
			if _, err := tx.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS pg_search`); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `CREATE SCHEMA `+schema)
		return err
	})
	if err != nil {
		t.Fatalf("prepare test schema: %v", err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), base)
		if err == nil {
			c.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
			c.Close(context.Background())
		}
	})
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	sep := "?"
	if u.RawQuery != "" {
		sep = "&"
	}
	return base + sep + "options=-c%20search_path%3D" + schema + "%2Cpublic"
}
