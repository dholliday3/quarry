package sqlite

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/search"
)

// MeasureVectorScan times one exact vector search over passages random
// vectors of dims dimensions on this machine, held as opt says (workers 0 for
// GOMAXPROCS). It excludes rescoring, which reads a few hundred vectors from the file. It needs up to passages*dims*4 bytes of memory while it runs. The
// advisor scales its result to project search time for a whole workspace.
func MeasureVectorScan(ctx context.Context, dims, passages int, opt Options) (time.Duration, error) {
	v := newVectors(opt.workers(), !opt.FullPrecision)
	rng := rand.New(rand.NewPCG(1, 2))
	sp := v.space(spaceKey{"t", "m", dims})
	sp.reserve(passages)
	vec := make([]float32, dims)
	var d *docEntry
	for i := range passages {
		// Two passages a document, so permissions are checked about as
		// often as in a real workspace.
		if i%2 == 0 {
			d = &docEntry{id: fmt.Sprint(i), source: "s", acl: []string{"group:x:1", acl.Public}}
		}
		for j := range vec {
			vec[j] = rng.Float32()*2 - 1
		}
		sp.add(int64(i), d, vec)
	}
	q := search.Query{TenantID: "t", Model: "m", Vector: vec, Tokens: []string{acl.Public}}
	best := time.Duration(1<<63 - 1)
	for range 3 {
		start := time.Now()
		// As many candidates as the engine's default search (10 results, 30
		// passages) rescores.
		if _, err := v.search(ctx, q, search.Candidates(30)*rescoreDepth); err != nil {
			return 0, err
		}
		best = min(best, time.Since(start))
	}
	return best, nil
}
