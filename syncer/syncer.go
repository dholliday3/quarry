// Package syncer runs connectors: it takes a source's lease, pulls batches,
// applies them through the engine and saves the cursor after each, so a run
// that stops resumes where it left off and two servers never sync the same
// source at once.
package syncer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
)

type Runner struct {
	Engine   *engine.Engine
	Registry *connector.Registry
	Env      connector.Env
	Secrets  *secrets.Secrets
	// Holder names this server in leases.
	Holder string
	// Interval between scheduled syncs of a source.
	Interval time.Duration
	// Lease is how long a run holds a source without renewing, so also how
	// long a crashed server holds up the source's next run.
	Lease time.Duration
	// Workers is how many sources sync at once on this server.
	Workers int
	// FetchTTL is how long a source's live reader is kept; 0 means
	// fetchTTL.
	FetchTTL time.Duration

	defaulted sync.Once

	mu      sync.Mutex
	running map[string]bool

	// Live readers by source id, kept for fetchTTL, and the builds under
	// way, by source id and config digest.
	fetchMu  sync.Mutex
	fetchers map[string]cachedFetcher
	building singleflight.Group
}

// fetchTTL is how long a source's live reader serves Fetches before it is
// built again, unless Runner.FetchTTL says otherwise. Keeping it lets the caches a connector holds for Fetch (a
// workspace's people, a domain's users) serve more than one read.
const fetchTTL = 10 * time.Minute

type cachedFetcher struct {
	f connector.Fetcher
	// config is a digest of the kind and the config with its secrets
	// resolved: a changed config or secret builds a new reader.
	config  [sha256.Size]byte
	expires time.Time
}

// defaults fills in what is unset, once: runs start in many goroutines.
func (r *Runner) defaults() {
	r.defaulted.Do(func() {
		if r.Holder == "" {
			h, _ := os.Hostname()
			r.Holder = fmt.Sprintf("%s:%d", h, os.Getpid())
		}
		if r.Interval == 0 {
			r.Interval = 15 * time.Minute
		}
		if r.Lease == 0 {
			r.Lease = 30 * time.Second
		}
		if r.Workers == 0 {
			r.Workers = 2
		}
	})
}

// Build makes the connector for a stored source, with secrets resolved.
// Its config was checked strictly when the source was made; here a key the
// connector does not read is logged and ignored, so it cannot stop a
// source whose config cannot be edited.
func (r *Runner) Build(ctx context.Context, src model.Source) (connector.Connector, error) {
	cfg, err := r.Secrets.Resolve(ctx, src.TenantID, src.Config)
	if err != nil {
		return nil, err
	}
	return r.build(src, cfg)
}

func (r *Runner) build(src model.Source, cfg json.RawMessage) (connector.Connector, error) {
	env := r.Env
	env.StoredConfig = true
	if env.Log != nil {
		env.Log = env.Log.With("source", src.Name, "kind", src.Kind)
	}
	return r.Registry.Build(src.Kind, cfg, env)
}

// Fetcher returns the live reader for an index-only source; it is the
// engine's LiveFetch hook. A source's reader is kept for fetchTTL and
// shared by concurrent Fetches; a change to its config or to a secret it
// uses builds a new one.
func (r *Runner) Fetcher(ctx context.Context, src model.Source) (connector.Fetcher, error) {
	cfg, err := r.Secrets.Resolve(ctx, src.TenantID, src.Config)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(append([]byte(src.Kind+"\x00"), cfg...))
	if f, ok := r.cachedFetcher(src.ID, digest, time.Now()); ok {
		return f, nil
	}
	// One build per source and config at a time: concurrent first Fetches
	// share the build under way rather than each building a reader. Other
	// sources aren't held up, a Fetch whose request ends stops waiting
	// (the build goes on, and its reader is kept for the next), and a
	// finished build leaves nothing behind but its reader.
	ch := r.building.DoChan(src.ID+"\x00"+hex.EncodeToString(digest[:]), func() (any, error) {
		return r.buildFetcher(src, cfg, digest)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(connector.Fetcher), nil
	}
}

// buildFetcher builds a source's live reader and keeps it. It runs in a
// goroutine of its own (see Fetcher), so a connector that panics while
// being built fails the Fetches waiting on it rather than the server.
func (r *Runner) buildFetcher(src model.Source, cfg json.RawMessage, digest [32]byte) (f connector.Fetcher, err error) {
	defer func() {
		if p := recover(); p != nil {
			f, err = nil, fmt.Errorf("building the %s connector failed: %v", src.Kind, p)
		}
	}()
	now := time.Now()
	if f, ok := r.cachedFetcher(src.ID, digest, now); ok {
		return f, nil
	}
	c, err := r.build(src, cfg)
	if err != nil {
		return nil, err
	}
	f, ok := c.(connector.Fetcher)
	if !ok {
		return nil, fmt.Errorf("%s sources cannot read items live", src.Kind)
	}
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	if r.fetchers == nil {
		r.fetchers = map[string]cachedFetcher{}
	}
	// Drop expired readers, such as those of deleted sources.
	for id, c := range r.fetchers {
		if !now.Before(c.expires) {
			delete(r.fetchers, id)
		}
	}
	ttl := r.FetchTTL
	if ttl <= 0 {
		ttl = fetchTTL
	}
	r.fetchers[src.ID] = cachedFetcher{f: f, config: digest, expires: now.Add(ttl)}
	return f, nil
}

// cachedFetcher returns the source's kept reader if it was built from
// this config and hasn't expired.
func (r *Runner) cachedFetcher(id string, digest [32]byte, now time.Time) (connector.Fetcher, bool) {
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	c, ok := r.fetchers[id]
	if ok && c.config == digest && now.Before(c.expires) {
		return c.f, true
	}
	return nil, false
}

// Report says what one run did.
type Report struct {
	Stats   engine.Stats  `json:"stats"`
	Batches int           `json:"batches"`
	Took    time.Duration `json:"took_ns"`
}

// SyncOnce runs the source now. store.ErrFenced means another run holds it.
// A run stopped by ctx, as when the server shuts down, is no failure of the
// source: it is asked for again.
func (r *Runner) SyncOnce(ctx context.Context, src model.Source) (Report, error) {
	r.defaults()
	start := time.Now()
	fence, cursor, err := r.Engine.Store.BeginSync(ctx, src.ID, r.Holder, r.Lease)
	if err != nil {
		return Report{}, err
	}
	caller := ctx
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go r.heartbeat(ctx, cancel, fence)

	// src may have been read long ago: the scheduler's copy can wait minutes
	// for a free worker. A config change that committed since then has
	// already cleared the cursor and the lease, so this run took both, and
	// building the connector from the old copy would read everything under
	// the old config and save that cursor. Read the source again now that
	// the lease is held: a later change bumps the fence, which stops this
	// run's writes, so what is read here is what the run may use.
	var rep Report
	fresh, runErr := r.Engine.Store.GetSource(ctx, src.TenantID, src.ID)
	if runErr == nil {
		src = fresh
		rep, runErr = r.run(ctx, src, fence, cursor)
	}
	rep.Took = time.Since(start)
	if cause := context.Cause(ctx); cause != nil && errors.Is(cause, store.ErrFenced) {
		runErr = store.ErrFenced
	}
	// The run's context may be cancelled (shutdown); the lease is released
	// and the run recorded anyway, under a short deadline of their own.
	fin, finCancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer finCancel()
	log := r.Engine.Log.With("source", src.Name, "kind", src.Kind, "batches", rep.Batches, "took", rep.Took)
	if runErr != nil && caller.Err() != nil && !errors.Is(runErr, store.ErrFenced) {
		if err := r.Engine.Store.StopSync(fin, fence); err != nil {
			log.Warn("could not release a stopped sync's lease; it lapses by itself", "error", err)
		}
		r.recordRun(fin, src, start, rep, errStopped)
		log.Info("sync stopped with the server; it is asked for again")
		return rep, runErr
	}
	if err := r.Engine.Store.EndSync(fin, fence, runErr); err != nil && runErr == nil {
		runErr = err
	}
	r.recordRun(fin, src, start, rep, runErr)
	if runErr != nil {
		log.Warn("sync failed", "error", runErr)
	} else {
		log.Info("sync done", "upserted", rep.Stats.Upserted, "unchanged", rep.Stats.Unchanged, "deleted", rep.Stats.Deleted)
	}
	return rep, runErr
}

// recordRun adds the run to the source's history, when the backend keeps
// one. A run that lost its lease to another is not recorded: the other run
// reports for the source.
func (r *Runner) recordRun(ctx context.Context, src model.Source, start time.Time, rep Report, runErr error) {
	a, ok := r.Engine.Store.(store.Activity)
	if !ok || errors.Is(runErr, store.ErrFenced) {
		return
	}
	run := store.SyncRun{SourceID: src.ID, Started: start, Finished: start.Add(rep.Took), Batches: rep.Batches,
		Upserted: rep.Stats.Upserted, Unchanged: rep.Stats.Unchanged, Deleted: rep.Stats.Deleted, Failed: rep.Stats.Failed}
	if runErr != nil {
		run.Error = runErr.Error()
	}
	if err := a.RecordSyncRun(ctx, src.TenantID, run); err != nil {
		r.Engine.Log.Warn("could not record a sync run", "source", src.Name, "error", err)
	}
}

// run reads the source to its end. A panic (one odd item can trip a
// connector or a file reader) fails the run rather than the server.
func (r *Runner) run(ctx context.Context, src model.Source, fence store.Fence, cursor string) (rep Report, err error) {
	defer func() {
		if p := recover(); p != nil {
			r.Engine.Log.Error("panic during a sync", "source", src.ID, "kind", src.Kind, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			err = fmt.Errorf("syncing the %s source failed inside Quarry: %v", src.Kind, p)
		}
	}()
	conn, err := r.Build(ctx, src)
	if err != nil {
		return rep, err
	}
	for {
		batch, err := conn.NextBatch(ctx, cursor)
		if err != nil {
			return rep, err
		}
		st, err := r.Engine.Apply(ctx, fence, src.TenantID, src.ID, batch.Events)
		rep.Stats.Add(st)
		if err != nil {
			return rep, err
		}
		if err := r.Engine.Store.SaveCursor(ctx, fence, batch.Cursor); err != nil {
			return rep, err
		}
		cursor = batch.Cursor
		rep.Batches++
		if !batch.More {
			return rep, nil
		}
	}
}

// heartbeat renews the lease; losing it cancels the run, so a stalled
// server's writes stop and the cursor of a newer run is never overwritten.
func (r *Runner) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, f store.Fence) {
	t := time.NewTicker(r.Lease / 5)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := r.Engine.Store.RenewSync(ctx, f, r.Lease)
			if errors.Is(err, store.ErrFenced) {
				cancel(err)
				return
			}
			if err != nil && ctx.Err() == nil {
				// It may pass; if not, the lease lapses for others to take.
				r.Engine.Log.Warn("could not renew a sync lease; will try again", "source", f.SourceID, "error", err)
			}
		}
	}
}

// errStopped is what the history shows for a run its server stopped.
var errStopped = errors.New("stopped part way because the server shut down; the source is synced again")

// finishTimeout bounds releasing a lease and recording the run once a run
// stops, even when it stopped because its context was cancelled.
const finishTimeout = 10 * time.Second

// Run syncs due sources until ctx ends, and returns once every sync it
// started has released its lease, so the store can be closed after it.
func (r *Runner) Run(ctx context.Context) {
	r.defaults()
	sem := make(chan struct{}, r.Workers)
	var wg sync.WaitGroup
	defer wg.Wait()
	tick := time.NewTicker(store.RetryAfter)
	defer tick.Stop()
	for {
		due, err := r.Engine.Store.DueSources(ctx, r.Interval)
		if err != nil && ctx.Err() == nil {
			r.Engine.Log.Error("listing due sources failed", "error", err)
		}
		for _, src := range due {
			if !r.claim(src.ID) {
				continue
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				r.release(src.ID)
				return
			}
			wg.Go(func() {
				defer func() { <-sem; r.release(src.ID) }()
				if _, err := r.SyncOnce(ctx, src); errors.Is(err, store.ErrFenced) {
					r.Engine.Log.Debug("source is syncing elsewhere", "source", src.Name)
				}
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (r *Runner) claim(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running == nil {
		r.running = map[string]bool{}
	}
	if r.running[id] {
		return false
	}
	r.running[id] = true
	return true
}

func (r *Runner) release(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.running, id)
}
