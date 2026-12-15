package engine

import (
	"sync"
	"time"
)

// LiveCacheTTL is how long a live read of an index-only document is reused.
// Permissions are checked on every fetch, against the cached ACL too.
const LiveCacheTTL = 60 * time.Second

const (
	liveCacheSize = 512
	// liveCacheBytes caps the memory the cache holds; bodies can be large.
	liveCacheBytes = 64 << 20
	// maxCachedBody is the largest document cached. Big documents are
	// rarely fetched twice in a minute, and a few would crowd out the rest.
	maxCachedBody = 256 << 10
)

type cached struct {
	acl   []string
	title string
	body  string
	at    time.Time
}

// size is roughly what an entry holds in memory.
func (c cached) size() int {
	n := len(c.title) + len(c.body)
	for _, t := range c.acl {
		n += len(t)
	}
	return n
}

type liveCache struct {
	mu      sync.Mutex
	entries map[string]cached
	bytes   int
	// set says SetLiveCache chose the budget below; otherwise the
	// defaults, liveCacheBytes and maxCachedBody, apply.
	set              bool
	budget, maxEntry int
}

// SetLiveCache sets the memory the live-read cache may hold (0 turns it
// off) and the largest document it keeps. Call it before serving.
func (e *Engine) SetLiveCache(budget, maxDocument int) {
	e.cache.mu.Lock()
	defer e.cache.mu.Unlock()
	e.cache.set, e.cache.budget, e.cache.maxEntry = true, budget, maxDocument
}

func (c *liveCache) limits() (budget, maxEntry int) {
	if c.set {
		return c.budget, c.maxEntry
	}
	return liveCacheBytes, maxCachedBody
}

func (c *liveCache) get(id string) (cached, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[id]
	if !ok || time.Since(e.at) > LiveCacheTTL {
		return cached{}, false
	}
	return e, true
}

func (c *liveCache) put(id string, e cached) {
	size := e.size()
	c.mu.Lock()
	defer c.mu.Unlock()
	budget, maxEntry := c.limits()
	if len(e.body) > maxEntry || size > budget {
		return
	}
	if c.entries == nil {
		c.entries = map[string]cached{}
	}
	c.remove(id)
	full := func() bool { return len(c.entries) >= liveCacheSize || c.bytes+size > budget }
	if full() {
		for k, v := range c.entries {
			if time.Since(v.at) > LiveCacheTTL {
				c.remove(k)
			}
		}
		// Then any entries, until the new one fits.
		for k := range c.entries {
			if !full() {
				break
			}
			c.remove(k)
		}
	}
	e.at = time.Now()
	c.entries[id] = e
	c.bytes += size
}

func (c *liveCache) remove(id string) {
	if old, ok := c.entries[id]; ok {
		c.bytes -= old.size()
		delete(c.entries, id)
	}
}
