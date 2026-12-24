package engine

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/dholliday3/quarry/store"
)

// vectorSize remembers the size of the vectors the embedder gives queries.
// Search compares a query only with passages of its own size, so that is the
// one size a passage may have.
type vectorSize struct {
	mu     sync.Mutex
	dims   int
	probes int
	// failed is when, and why, the embedder last could not say.
	failed   error
	failedAt time.Time
	// changed holds the tenants already told of a change of size since this
	// server started; nil means there was none.
	changed map[string]bool
}

// probeAgain is how long an embedder that could not say its size is left
// alone, so passages do not each wait for one that hangs.
const probeAgain = time.Minute

// querySize returns the size of the embedder's query vectors, asking it for
// one when it is not known or again is set.
func (e *Engine) querySize(ctx context.Context, again bool) (int, error) {
	e.size.mu.Lock()
	defer e.size.mu.Unlock()
	if e.size.dims > 0 && !again {
		return e.size.dims, nil
	}
	if e.size.failed != nil && time.Since(e.size.failedAt) < probeAgain {
		return 0, e.size.failed
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, or(e.Limits.EmbedQuery, embedQueryTimeout))
	defer cancel()
	// A new text each time: query vectors may be cached.
	e.size.probes++
	v, err := e.Embedder.EmbedQuery(ctx, "vector size check "+strconv.Itoa(e.size.probes))
	if err != nil {
		if parent.Err() == nil {
			e.size.failed, e.size.failedAt = err, time.Now()
		}
		return 0, err
	}
	e.size.failed = nil
	if e.size.dims > 0 && e.size.dims != len(v) {
		e.size.changed = map[string]bool{}
	}
	e.size.dims = len(v)
	return e.size.dims, nil
}

// checkVectorSize refuses passage vectors no query would be compared with.
// If the embedder cannot say what size queries get, the passages are taken
// as they are: it is failing, not wrong.
func (e *Engine) checkVectorSize(ctx context.Context, tenantID string, dims int) error {
	if dims == 0 {
		return nil // no vectors
	}
	want, err := e.querySize(ctx, false)
	if err == nil && want != dims {
		// The endpoint may have changed since it was asked.
		want, err = e.querySize(ctx, true)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.Log.Warn("could not check the size of the embedding model's vectors", "error", err)
		return nil
	}
	if want != dims {
		return fmt.Errorf("embed: %s gave passages vectors of %d dimensions but queries %d, so vector search could never find them; check the embeddings endpoint",
			e.Embedder.Model(), dims, want)
	}
	return e.noteNewSize(ctx, tenantID)
}

// noteNewSize forgets the size recorded for the tenant once the endpoint has
// changed it, so the next start looks for passages of the other size.
func (e *Engine) noteNewSize(ctx context.Context, tenantID string) error {
	e.size.mu.Lock()
	defer e.size.mu.Unlock()
	if e.size.changed == nil || e.size.changed[tenantID] {
		return nil
	}
	if m, ok := e.Store.(store.Meta); ok {
		if err := m.SetMeta(ctx, metaVectorSize(tenantID), ""); err != nil {
			return err
		}
	}
	e.size.changed[tenantID] = true
	return nil
}

func metaVectorSize(tenantID string) string { return "vector_size:" + tenantID }

// rebuildWrongSizes indexes again documents whose vectors are of another
// size than the model gives queries now: the endpoint behind the model's name
// changed, or they were stored before the size was checked. The passages are
// only looked through when the size differs from the one last recorded.
func (e *Engine) rebuildWrongSizes(ctx context.Context, m store.Meta, tenantID string) error {
	key := metaVectorSize(tenantID)
	have, err := m.Meta(ctx, key)
	if err != nil {
		return err
	}
	dims, err := e.querySize(ctx, false)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.Log.Warn("could not ask the embedding model for its vectors' size; it is asked again on the next start", "error", err)
		return nil
	}
	want := e.Embedder.Model() + " " + strconv.Itoa(dims)
	if have == want {
		return nil
	}
	ids, err := m.ForgetWrongSizes(ctx, tenantID, e.Embedder.Model(), dims)
	if err != nil {
		return err
	}
	for _, id := range ids {
		src, err := e.Store.GetSource(ctx, tenantID, id)
		if err != nil {
			return err
		}
		e.Log.Warn("some documents have vectors of another size than the model gives now, so vector search could not find them; indexing them again", "source", src.Name, "dimensions", dims)
		if err := e.rebuild(ctx, m, src); err != nil {
			return err
		}
	}
	return m.SetMeta(ctx, key, want)
}
