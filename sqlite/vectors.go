package sqlite

import (
	"container/heap"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"sort"
	"sync"

	"github.com/dholliday3/quarry/search"
)

// vectors keeps every embedding in memory so a vector search is one exact
// pass over the passages the caller may see. Permissions are checked before
// a passage is scored, so filtering never costs recall (an approximate index
// that filters afterwards can run out of candidates).
//
// Embeddings are grouped into spaces by tenant, model and size; vectors of
// different models are never compared.
type vectors struct {
	workers int
	// int8 keeps each vector as bytes plus a scale: a quarter of the
	// memory and of the memory traffic per search. Candidates are then
	// rescored exactly from the stored float32 vectors.
	int8 bool

	mu     sync.RWMutex
	spaces map[spaceKey]*space
	// docs maps a document id to its entry, shared by its passages, so an
	// ACL change is one update.
	docs map[string]*docEntry
}

type spaceKey struct {
	tenant string
	model  string
	dims   int
}

type docEntry struct {
	id     string
	source string
	acl    []string
	// updated and author are for date and author filters.
	updated int64
	author  string
	// where lists the document's passages: space and slot.
	where []slot
}

type slot struct {
	sp *space
	i  int
}

// space is one contiguous arena of same-size vectors. Deleted slots are
// tombstoned (doc == nil) and the arena is compacted when they pile up.
type space struct {
	dims  int
	int8  bool
	data  []float32 // float32 mode: len = n * dims
	q     []int8    // int8 mode: len = n * dims
	scale []float32 // int8 mode: value = q * scale
	ids   []int64
	docs  []*docEntry
	norms []float32 // of the original vector
	dead  int
}

func newVectors(workers int, int8 bool) *vectors {
	return &vectors{workers: max(workers, 1), int8: int8, spaces: map[spaceKey]*space{}, docs: map[string]*docEntry{}}
}

// change is what a committed transaction did, for the in-memory copy.
type change struct {
	// removed documents lose all their passages.
	removed []string
	// put replaces a document's passages (and ACL).
	put []putDoc
	// acl changes a document's ACL only.
	acl map[string][]string
}

type putDoc struct {
	id, tenant, source, model string
	acl                       []string
	updated                   int64
	author                    string
	passages                  []vecPassage
}

type vecPassage struct {
	id  int64
	vec []float32
}

func (c *change) remove(ids ...string) { c.removed = append(c.removed, ids...) }

func (c *change) setACL(id string, acl []string) {
	if c.acl == nil {
		c.acl = map[string][]string{}
	}
	c.acl[id] = acl
}

func (v *vectors) apply(c *change) {
	if len(c.removed) == 0 && len(c.put) == 0 && len(c.acl) == 0 {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, id := range c.removed {
		v.drop(id)
	}
	for _, p := range c.put {
		v.drop(p.id)
		d := &docEntry{id: p.id, source: p.source, acl: p.acl, updated: p.updated, author: p.author}
		for _, ps := range p.passages {
			if len(ps.vec) == 0 {
				continue
			}
			sp := v.space(spaceKey{p.tenant, p.model, len(ps.vec)})
			d.where = append(d.where, slot{sp, sp.add(ps.id, d, ps.vec)})
		}
		v.docs[p.id] = d
	}
	for id, acl := range c.acl {
		if d, ok := v.docs[id]; ok {
			d.acl = acl
		}
	}
	for k, sp := range v.spaces {
		if sp.live() == 0 {
			delete(v.spaces, k)
			continue
		}
		if sp.dead > 1024 && sp.dead*4 > len(sp.ids) {
			sp.compact()
		}
	}
}

func (v *vectors) drop(docID string) {
	d, ok := v.docs[docID]
	if !ok {
		return
	}
	for _, s := range d.where {
		if s.sp.docs[s.i] == d {
			s.sp.docs[s.i] = nil
			s.sp.dead++
		}
	}
	delete(v.docs, docID)
}

func (v *vectors) space(k spaceKey) *space {
	sp, ok := v.spaces[k]
	if !ok {
		sp = &space{dims: k.dims, int8: v.int8}
		v.spaces[k] = sp
	}
	return sp
}

// reserve makes room for n more vectors, so a bulk load does not copy the
// arena as it grows.
func (sp *space) reserve(n int) {
	if sp.int8 {
		sp.q = slices.Grow(sp.q, n*sp.dims)
		sp.scale = slices.Grow(sp.scale, n)
	} else {
		sp.data = slices.Grow(sp.data, n*sp.dims)
	}
	sp.ids = slices.Grow(sp.ids, n)
	sp.docs = slices.Grow(sp.docs, n)
	sp.norms = slices.Grow(sp.norms, n)
}

func (sp *space) live() int { return len(sp.ids) - sp.dead }

func (sp *space) add(id int64, d *docEntry, vec []float32) int {
	if sp.int8 {
		start := len(sp.q)
		sp.q = slices.Grow(sp.q, len(vec))[:start+len(vec)]
		sp.scale = append(sp.scale, quantize(vec, sp.q[start:]))
	} else {
		sp.data = append(sp.data, vec...)
	}
	sp.ids = append(sp.ids, id)
	sp.docs = append(sp.docs, d)
	sp.norms = append(sp.norms, norm(vec))
	return len(sp.ids) - 1
}

// compact drops tombstones and repoints the documents at their new slots.
func (sp *space) compact() {
	n := 0
	for i, d := range sp.docs {
		if d == nil {
			continue
		}
		if n != i {
			if sp.int8 {
				copy(sp.q[n*sp.dims:(n+1)*sp.dims], sp.q[i*sp.dims:(i+1)*sp.dims])
				sp.scale[n] = sp.scale[i]
			} else {
				copy(sp.data[n*sp.dims:(n+1)*sp.dims], sp.data[i*sp.dims:(i+1)*sp.dims])
			}
			sp.ids[n], sp.docs[n], sp.norms[n] = sp.ids[i], d, sp.norms[i]
			for j := range d.where {
				if d.where[j].sp == sp && d.where[j].i == i {
					d.where[j].i = n
				}
			}
		}
		n++
	}
	if sp.int8 {
		sp.q, sp.scale = slices.Clip(sp.q[:n*sp.dims]), sp.scale[:n]
	} else {
		sp.data = slices.Clip(sp.data[:n*sp.dims])
	}
	sp.ids, sp.docs, sp.norms = sp.ids[:n], sp.docs[:n], sp.norms[:n]
	clear(sp.docs[n:cap(sp.docs)])
	sp.dead = 0
}

// stats reports what is held in memory.
func (v *vectors) stats() (passages int, bytes int64) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	for _, sp := range v.spaces {
		passages += sp.live()
		bytes += int64(cap(sp.data))*4 + int64(cap(sp.q)) + int64(cap(sp.scale))*4 + int64(cap(sp.ids))*8 + int64(cap(sp.docs))*8 + int64(cap(sp.norms))*4
	}
	return passages, bytes
}

// search returns the n passages most similar to q that the tokens may see,
// best first, scored by cosine similarity.
func (v *vectors) search(ctx context.Context, q search.Query, n int) ([]search.Hit, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	sp := v.spaces[spaceKey{q.TenantID, q.Model, len(q.Vector)}]
	if sp == nil || n <= 0 {
		return nil, nil
	}
	tokens := make(map[string]bool, len(q.Tokens))
	for _, t := range q.Tokens {
		tokens[t] = true
	}
	var srcs map[string]bool
	if len(q.SourceIDs) > 0 {
		srcs = make(map[string]bool, len(q.SourceIDs))
		for _, s := range q.SourceIDs {
			srcs[s] = true
		}
	}
	filtered := q.Filtered()
	visible := func(d *docEntry) bool {
		return (srcs == nil || srcs[d.source]) && slices.ContainsFunc(d.acl, func(a string) bool { return tokens[a] }) &&
			(!filtered || q.Admits(d.source, d.updated, d.author))
	}
	qn := norm(q.Vector)
	if qn == 0 {
		return nil, nil
	}
	var q8 []int8
	var qscale float32
	if sp.int8 {
		q8 = make([]int8, len(q.Vector))
		qscale = quantize(q.Vector, q8)
	}
	total := len(sp.ids)
	workers := v.workers
	if total < 8192 {
		workers = 1
	}
	per := (total + workers - 1) / workers
	results := make([]topK, workers)
	var wg sync.WaitGroup
	for w := range workers {
		lo, hi := w*per, min((w+1)*per, total)
		if lo >= hi {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			top := topK{k: n}
			// A document's passages sit together, so remembering the last
			// document checks visibility about once per document.
			var last *docEntry
			lastOK := false
			for i := lo; i < hi; i++ {
				if i&4095 == 0 && ctx.Err() != nil {
					return
				}
				d := sp.docs[i]
				if d == nil || sp.norms[i] == 0 {
					continue
				}
				if d != last {
					last, lastOK = d, visible(d)
				}
				if !lastOK {
					continue
				}
				var s float32
				if sp.int8 {
					s = float32(dot8(q8, sp.q[i*sp.dims:(i+1)*sp.dims])) * qscale * sp.scale[i] / (qn * sp.norms[i])
				} else {
					s = dot(q.Vector, sp.data[i*sp.dims:(i+1)*sp.dims]) / (qn * sp.norms[i])
				}
				top.offer(search.Hit{PassageID: sp.ids[i], DocumentID: d.id, Score: float64(s)})
			}
			results[w] = top
		}()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var all []search.Hit
	for _, r := range results {
		all = append(all, r.h...)
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].Score != all[j].Score {
			return all[i].Score > all[j].Score
		}
		return all[i].PassageID < all[j].PassageID
	})
	if len(all) > n {
		all = all[:n]
	}
	return all, nil
}

// topK is a min-heap of the best k hits seen.
type topK struct {
	k int
	h hitHeap
}

func (t *topK) offer(h search.Hit) {
	if len(t.h) < t.k {
		heap.Push(&t.h, h)
	} else if better(h, t.h[0]) {
		t.h[0] = h
		heap.Fix(&t.h, 0)
	}
}

func better(a, b search.Hit) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.PassageID < b.PassageID
}

type hitHeap []search.Hit

func (h hitHeap) Len() int           { return len(h) }
func (h hitHeap) Less(i, j int) bool { return better(h[j], h[i]) }
func (h hitHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *hitHeap) Push(x any)        { *h = append(*h, x.(search.Hit)) }
func (h *hitHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// dot and dot8 work eight lanes at a time on re-sliced windows, which lets
// the compiler drop bounds checks; about a third faster than a plain loop.
func dot(a, b []float32) float32 {
	n := len(a)
	b = b[:n]
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+8 <= n; i += 8 {
		x := a[i : i+8 : i+8]
		y := b[i : i+8 : i+8]
		s0 += x[0]*y[0] + x[4]*y[4]
		s1 += x[1]*y[1] + x[5]*y[5]
		s2 += x[2]*y[2] + x[6]*y[6]
		s3 += x[3]*y[3] + x[7]*y[7]
	}
	for ; i < n; i++ {
		s0 += a[i] * b[i]
	}
	return s0 + s1 + s2 + s3
}

func dot8(a, b []int8) int32 {
	n := len(a)
	b = b[:n]
	var s0, s1, s2, s3 int32
	i := 0
	for ; i+8 <= n; i += 8 {
		x := a[i : i+8 : i+8]
		y := b[i : i+8 : i+8]
		s0 += int32(x[0])*int32(y[0]) + int32(x[4])*int32(y[4])
		s1 += int32(x[1])*int32(y[1]) + int32(x[5])*int32(y[5])
		s2 += int32(x[2])*int32(y[2]) + int32(x[6])*int32(y[6])
		s3 += int32(x[3])*int32(y[3]) + int32(x[7])*int32(y[7])
	}
	for ; i < n; i++ {
		s0 += int32(a[i]) * int32(b[i])
	}
	return s0 + s1 + s2 + s3
}

// quantize writes v as int8 into q and returns the scale: v[i] ~ q[i]*scale.
func quantize(v []float32, q []int8) float32 {
	var m float32
	for _, x := range v {
		if x < 0 {
			x = -x
		}
		m = max(m, x)
	}
	if m == 0 {
		clear(q)
		return 0
	}
	inv := 127 / m
	q = q[:len(v)]
	for i, x := range v {
		f := x * inv
		if f >= 0 {
			q[i] = int8(min(f+0.5, 127))
		} else {
			q[i] = int8(max(f-0.5, -127))
		}
	}
	return m / 127
}

func norm(v []float32) float32 { return float32(math.Sqrt(float64(dot(v, v)))) }

func encodeVector(v []float32) []byte {
	if len(v) == 0 {
		return nil
	}
	b := make([]byte, 4*len(v))
	for i, x := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return b
}

func decodeVector(b []byte) []float32 {
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return v
}
