package engine

import (
	"sync"
	"time"
)

// LiveCacheTTL is how long a live read of an index-only document is reused.
// Permissions are checked on every fetch, against the cached ACL too.
const LiveCacheTTL = 60 * time.Second

const liveCacheSize = 512

type cached struct {
	acl   []string
	title string
	body  string
	at    time.Time
}

type liveCache struct {
	mu      sync.Mutex
	entries map[string]cached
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
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]cached{}
	}
	if len(c.entries) >= liveCacheSize {
		for k, v := range c.entries {
			if time.Since(v.at) > LiveCacheTTL || len(c.entries) >= liveCacheSize {
				delete(c.entries, k)
			}
		}
	}
	e.at = time.Now()
	c.entries[id] = e
}
