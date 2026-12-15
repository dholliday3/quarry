package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/search"
)

// The search.* settings change how many documents a search returns.
func TestLimits(t *testing.T) {
	var e Engine
	for n, want := range map[int]int{0: DefaultLimit, 5: 5, 500: MaxLimit} {
		if got := e.limit(n); got != want {
			t.Errorf("default limits: %d gives %d, want %d", n, got, want)
		}
	}
	e.Limits = Limits{DefaultLimit: 3, MaxLimit: 120}
	for n, want := range map[int]int{0: 3, 100: 100, 500: 120} {
		if got := e.limit(n); got != want {
			t.Errorf("set limits: %d gives %d, want %d", n, got, want)
		}
	}
	if e.MaxResults() != 120 || e.DefaultResults() != 3 {
		t.Errorf("MaxResults %d, DefaultResults %d", e.MaxResults(), e.DefaultResults())
	}
	if got := or(e.Limits.AssistRewrite, rewriteTimeout); got != rewriteTimeout {
		t.Errorf("unset assist timeout: %v", got)
	}
	e.Limits.AssistRewrite = time.Second
	if got := or(e.Limits.AssistRewrite, rewriteTimeout); got != time.Second {
		t.Errorf("set assist timeout: %v", got)
	}
}

func TestPassagesPerDocument(t *testing.T) {
	hits := []search.Hit{{DocumentID: "a"}, {DocumentID: "a"}, {DocumentID: "a"}, {DocumentID: "b"}}
	for perDoc, want := range map[int]int{1: 2, 2: 3, 3: 4} {
		kept, docs := bestPerDocument(hits, perDoc)
		if len(kept) != want || docs != 2 {
			t.Errorf("%d per document: kept %d of %d documents, want %d", perDoc, len(kept), docs, want)
		}
	}
}

// fetch.cache_bytes and fetch.cache_max_document_bytes: SetLiveCache
// changes the budget, and 0 turns the cache off.
func TestSetLiveCache(t *testing.T) {
	var e Engine
	e.SetLiveCache(1000, 100)
	e.cache.put("small", cached{body: strings.Repeat("x", 100)})
	e.cache.put("big", cached{body: strings.Repeat("x", 101)})
	if _, ok := e.cache.get("small"); !ok {
		t.Error("a document within the set size was not kept")
	}
	if _, ok := e.cache.get("big"); ok {
		t.Error("a document over the set size was kept")
	}
	for i := range 20 {
		e.cache.put(strings.Repeat("k", i+1), cached{body: strings.Repeat("x", 90)})
	}
	if e.cache.bytes > 1000 {
		t.Errorf("the cache holds %d bytes, over its 1000 budget", e.cache.bytes)
	}
	e.SetLiveCache(0, 100)
	e.cache.put("off", cached{body: "x"})
	if _, ok := e.cache.get("off"); ok {
		t.Error("a cache set to 0 bytes kept a document")
	}
}
