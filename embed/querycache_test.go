package embed

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type counting struct {
	Hash
	calls atomic.Int32
}

func (c *counting) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	c.calls.Add(1)
	return c.Hash.EmbedQuery(ctx, text)
}

func TestQueryCache(t *testing.T) {
	inner := &counting{Hash: Hash{Dims: 8}}
	e := CacheQueries(inner, 2, time.Hour).(*QueryCache)
	now := time.Now()
	e.now = func() time.Time { return now }
	ctx := context.Background()
	a1, _ := e.EmbedQuery(ctx, "alpha")
	a1[0] = 99 // a caller changing its copy must not change the cache
	a2, _ := e.EmbedQuery(ctx, "alpha")
	if inner.calls.Load() != 1 || a2[0] == 99 {
		t.Fatalf("calls %d, cached vector changed: %v", inner.calls.Load(), a2[0] == 99)
	}
	e.EmbedQuery(ctx, "beta")
	e.EmbedQuery(ctx, "gamma") // pushes out alpha, the least recently used
	e.EmbedQuery(ctx, "alpha")
	if inner.calls.Load() != 4 {
		t.Errorf("after eviction: %d calls", inner.calls.Load())
	}
	now = now.Add(2 * time.Hour)
	e.EmbedQuery(ctx, "alpha")
	if inner.calls.Load() != 5 {
		t.Errorf("an expired entry was used: %d calls", inner.calls.Load())
	}
	if CacheQueries(inner, 0, time.Hour) != Embedder(inner) {
		t.Error("size 0 should not cache")
	}
}

// Tenants do not share entries, so one tenant's searches cannot be seen in
// another's response times.
func TestQueryCacheKeepsTenantsApart(t *testing.T) {
	inner := &counting{Hash: Hash{Dims: 8}}
	e := CacheQueries(inner, 10, time.Hour)
	a, b := WithTenant(context.Background(), "a"), WithTenant(context.Background(), "b")
	e.EmbedQuery(a, "merger plans")
	e.EmbedQuery(b, "merger plans")
	if n := inner.calls.Load(); n != 2 {
		t.Fatalf("a second tenant's query was answered from the first's cache (%d model calls)", n)
	}
	e.EmbedQuery(a, "merger plans")
	if n := inner.calls.Load(); n != 2 {
		t.Fatalf("a tenant's repeated query missed the cache (%d model calls)", n)
	}
}
