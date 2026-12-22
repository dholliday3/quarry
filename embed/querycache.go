package embed

import (
	"container/list"
	"context"
	"crypto/sha256"
	"sync"
	"time"
)

// QueryCache keeps the embeddings of recent queries, so a repeated search
// skips the model's round trip. Entries are keyed by tenant (WithTenant),
// model and text, kept for a while (TTL) and dropped oldest-used first past
// a size. Passages are not cached. Keying by tenant keeps one tenant's
// searches from showing in another's timing: a fast answer would tell that
// someone else had just searched the same words.
type QueryCache struct {
	Embedder
	size int
	ttl  time.Duration
	now  func() time.Time

	mu    sync.Mutex
	items map[string]*list.Element
	order *list.List // front is most recently used
}

type tenantKey struct{}

// WithTenant tells embedders which tenant a query is for; the engine sets
// it on every search. QueryCache keeps each tenant's entries apart.
func WithTenant(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenantID)
}

func tenantOf(ctx context.Context) string {
	t, _ := ctx.Value(tenantKey{}).(string)
	return t
}

type cached struct {
	key string
	v   []float32
	at  time.Time
}

// maxCachedQuery is the longest query text cached; longer ones are rare,
// and keying on them would let a few hold a lot of memory.
const maxCachedQuery = 4096

// CacheQueries wraps e with a cache of up to size query embeddings, each
// kept up to ttl (0: until pushed out). A size of 0 or less returns e as it
// is.
func CacheQueries(e Embedder, size int, ttl time.Duration) Embedder {
	if size <= 0 {
		return e
	}
	return &QueryCache{Embedder: e, size: size, ttl: ttl, now: time.Now, items: map[string]*list.Element{}, order: list.New()}
}

// EmbedQuery implements Embedder.
func (c *QueryCache) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	if len(text) > maxCachedQuery {
		return c.Embedder.EmbedQuery(ctx, text)
	}
	sum := sha256.Sum256([]byte(tenantOf(ctx) + "\x00" + c.Model() + "\x00" + text))
	key := string(sum[:])
	c.mu.Lock()
	if el, ok := c.items[key]; ok {
		e := el.Value.(*cached)
		if c.ttl <= 0 || c.now().Sub(e.at) < c.ttl {
			c.order.MoveToFront(el)
			v := append([]float32(nil), e.v...)
			c.mu.Unlock()
			return v, nil
		}
		c.order.Remove(el)
		delete(c.items, key)
	}
	c.mu.Unlock()
	v, err := c.Embedder.EmbedQuery(ctx, text)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.order.Remove(el)
	}
	c.items[key] = c.order.PushFront(&cached{key: key, v: append([]float32(nil), v...), at: c.now()})
	for c.order.Len() > c.size {
		old := c.order.Back()
		c.order.Remove(old)
		delete(c.items, old.Value.(*cached).key)
	}
	return v, nil
}

// MinSimilarity passes on the wrapped embedder's threshold.
func (c *QueryCache) MinSimilarity() float64 {
	if m, ok := c.Embedder.(MinSimilarity); ok {
		return m.MinSimilarity()
	}
	return 0
}

// Requests passes on how many requests the wrapped embedder keeps in flight.
func (c *QueryCache) Requests() int {
	if p, ok := c.Embedder.(Parallel); ok {
		return p.Requests()
	}
	return 1
}

// Unwrap is the embedder behind the cache.
func (c *QueryCache) Unwrap() Embedder { return c.Embedder }
