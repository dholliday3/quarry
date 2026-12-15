package engine

import (
	"fmt"
	"strings"
	"testing"
)

// The live-fetch cache holds a bounded amount of memory, not just a
// bounded number of entries, and does not keep very large bodies.
func TestLiveCacheStaysWithinItsByteBudget(t *testing.T) {
	var c liveCache
	c.put("huge", cached{body: strings.Repeat("x", maxCachedBody+1)})
	if _, ok := c.get("huge"); ok {
		t.Fatal("a body over the size limit was cached")
	}
	body := strings.Repeat("x", maxCachedBody)
	for i := range liveCacheSize {
		c.put(fmt.Sprint(i), cached{body: body, acl: []string{"public"}})
		if c.bytes > liveCacheBytes {
			t.Fatalf("after %d entries the cache holds %d bytes, over its %d budget", i+1, c.bytes, liveCacheBytes)
		}
	}
	if _, ok := c.get(fmt.Sprint(liveCacheSize - 1)); !ok {
		t.Fatal("the newest entry was not kept")
	}
	total := 0
	for _, e := range c.entries {
		total += e.size()
	}
	if total != c.bytes {
		t.Fatalf("the cache counts %d bytes but holds %d", c.bytes, total)
	}
	// Replacing an entry does not count it twice.
	c.put("0", cached{body: "small"})
	c.put("0", cached{body: "small"})
	total = 0
	for _, e := range c.entries {
		total += e.size()
	}
	if total != c.bytes {
		t.Fatalf("after replacing, the cache counts %d bytes but holds %d", c.bytes, total)
	}
}
