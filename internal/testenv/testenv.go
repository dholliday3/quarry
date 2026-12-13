// Package testenv builds an engine on a fresh test schema.
package testenv

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/internal/testdb"
	"github.com/dholliday3/quarry/model"
	pgsearch "github.com/dholliday3/quarry/search/postgres"
	"github.com/dholliday3/quarry/store"
)

const Tenant = "default"

// Engine returns an engine searching with Postgres and a hashing embedder.
func Engine(t testing.TB) *engine.Engine {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, testdb.URL(t), 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.EnsureTenant(ctx, Tenant, "Test"); err != nil {
		t.Fatal(err)
	}
	ix, err := pgsearch.Open(ctx, st.Pool, false)
	if err != nil {
		t.Fatal(err)
	}
	return &engine.Engine{Store: st, Index: ix, Embedder: embed.Hash{Dims: 64}, Log: Logger()}
}

// Source creates a source of the given kind.
func Source(t testing.TB, e *engine.Engine, kind, name string) model.Source {
	t.Helper()
	src, err := e.Store.CreateSource(context.Background(), model.Source{TenantID: Tenant, Kind: kind, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return src
}

// Logger is quiet unless QUARRY_TEST_LOG is set.
func Logger() *slog.Logger {
	if os.Getenv("QUARRY_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
