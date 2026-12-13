package storetest_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/sqlite"
	"github.com/dholliday3/quarry/storetest"
)

// Postgres needs QUARRY_TEST_DATABASE_URL, as the engine tests do.
func TestPostgres(t *testing.T) {
	storetest.Run(t, func(t testing.TB) *engine.Engine { return testenv.Engine(t) })
}

func TestSQLite(t *testing.T) { storetest.Run(t, sqliteEngine(sqlite.Options{})) }

func TestSQLiteFullPrecision(t *testing.T) {
	storetest.Run(t, sqliteEngine(sqlite.Options{FullPrecision: true}))
}

func sqliteEngine(opt sqlite.Options) storetest.Factory {
	return func(t testing.TB) *engine.Engine {
		ctx := context.Background()
		db, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "quarry.db"), opt)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := db.EnsureTenant(ctx, storetest.Tenant, "Test"); err != nil {
			t.Fatal(err)
		}
		return &engine.Engine{Store: db, Index: db, Embedder: embed.Hash{Dims: 64}, Log: testenv.Logger()}
	}
}
