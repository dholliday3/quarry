package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/search"
	"github.com/dholliday3/quarry/store"
)

// searchLogger writes searches to the store in the background, so a
// search never waits on its log line. When the queue is full, entries are
// dropped and counted rather than slowing searches down. close writes
// what is queued and stops it.
type searchLogger struct {
	st      store.Activity
	keep    time.Duration
	log     *slog.Logger
	queue   chan loggedSearch
	every   time.Duration // how often to flush
	pruned  time.Time
	dropped atomic.Int64
	stop    chan struct{}
	done    chan struct{}
	// writes holds every store call; close cancels it closeGrace after
	// it is called, so a slow database cannot hold up shutdown.
	writes     context.Context
	stopWrites context.CancelFunc
	closeGrace time.Duration
}

type loggedSearch struct {
	tenant string
	entry  store.SearchEntry
}

const searchLogQueue = 1024

// searchLogCloseGrace bounds how long close waits on the database: the
// server must stop within Docker's 10 seconds, after its requests have
// had their own grace.
const searchLogCloseGrace = 3 * time.Second

func newSearchLogger(st store.Activity, keep, every time.Duration, log *slog.Logger) *searchLogger {
	l := &searchLogger{st: st, keep: keep, log: log, queue: make(chan loggedSearch, searchLogQueue), every: every,
		stop: make(chan struct{}), done: make(chan struct{}), closeGrace: searchLogCloseGrace}
	l.writes, l.stopWrites = context.WithCancel(context.Background())
	go l.run()
	return l
}

// close writes the queued entries and stops the writer, giving the
// writes in flight and the last one closeGrace in all. Entries added
// after it, or not written in time, are dropped.
func (l *searchLogger) close() {
	close(l.stop)
	t := time.AfterFunc(l.closeGrace, l.stopWrites)
	<-l.done
	t.Stop()
	l.stopWrites()
}

func (l *searchLogger) add(tenant string, e store.SearchEntry) {
	select {
	case l.queue <- loggedSearch{tenant, e}:
	default:
		l.dropped.Add(1)
	}
}

func (l *searchLogger) run() {
	defer close(l.done)
	t := time.NewTicker(l.every)
	defer t.Stop()
	var pending []loggedSearch
	for {
		select {
		case e := <-l.queue:
			pending = append(pending, e)
			if len(pending) < 200 {
				continue
			}
		case <-t.C:
		case <-l.stop:
			// Only this goroutine reads the queue, so what it holds now
			// can be taken without blocking.
			for len(l.queue) > 0 {
				pending = append(pending, <-l.queue)
			}
			l.flush(pending)
			if n := l.dropped.Swap(0); n > 0 {
				l.log.Warn("search log queue full; entries dropped", "entries", n)
			}
			return
		}
		l.flush(pending)
		pending = pending[:0]
		if n := l.dropped.Swap(0); n > 0 {
			l.log.Warn("search log queue full; entries dropped", "entries", n)
		}
		if time.Since(l.pruned) > time.Hour {
			l.pruned = time.Now()
			ctx, cancel := context.WithTimeout(l.writes, time.Minute)
			if n, err := l.st.PruneSearchLog(ctx, time.Now().Add(-l.keep)); err != nil {
				l.log.Warn("pruning the search log failed", "error", err)
			} else if n > 0 {
				l.log.Debug("pruned the search log", "entries", n)
			}
			cancel()
		}
	}
}

func (l *searchLogger) flush(pending []loggedSearch) {
	if len(pending) == 0 {
		return
	}
	byTenant := map[string][]store.SearchEntry{}
	for _, p := range pending {
		byTenant[p.tenant] = append(byTenant[p.tenant], p.entry)
	}
	ctx, cancel := context.WithTimeout(l.writes, 30*time.Second)
	defer cancel()
	for tenant, entries := range byTenant {
		if err := l.st.LogSearches(ctx, tenant, entries); err != nil {
			l.log.Warn("writing the search log failed", "entries", len(entries), "error", err)
		}
	}
}

// maxLoggedQuery caps how much of a query the log keeps.
const maxLoggedQuery = 1000

// purgeSearchLog deletes a search log kept before the log was turned off.
func purgeSearchLog(st store.Activity, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if n, err := st.PruneSearchLog(ctx, time.Now().Add(time.Hour)); err != nil {
		log.Warn("deleting the old search log failed", "error", err)
	} else if n > 0 {
		log.Info("search log is off; deleted the entries kept before", "entries", n)
	}
}

// logSearch records one search, when the log is on.
func (s *server) logSearch(c *caller, via string, r engine.Request, results int, start time.Time) {
	if s.searchLog == nil {
		return
	}
	f := map[string]any{}
	if len(r.SourceIDs) > 0 {
		f["sources"] = r.SourceIDs
	}
	if r.UpdatedAfter != "" {
		f["updated_after"] = r.UpdatedAfter
	}
	if r.UpdatedBefore != "" {
		f["updated_before"] = r.UpdatedBefore
	}
	if len(r.Authors) > 0 {
		f["authors"] = r.Authors
	}
	if r.RecencyBoost > 0 {
		f["recency_boost"] = r.RecencyBoost
	}
	filters := ""
	if len(f) > 0 {
		b, _ := json.Marshal(f)
		filters = string(b)
	}
	mode := string(r.Mode)
	if mode == "" {
		mode = string(search.Hybrid)
	}
	query := r.Query
	if len(query) > maxLoggedQuery {
		query = strings.ToValidUTF8(query[:maxLoggedQuery], "")
	}
	s.searchLog.add(c.tenant, store.SearchEntry{At: start.UTC(), TokenID: c.token.ID, Principal: c.principal.Email, Via: via,
		Query: query, Mode: mode, Filters: filters, Results: results, TookMS: time.Since(start).Milliseconds()})
}

func (s *server) activity() (store.Activity, error) {
	a, ok := s.Engine.Store.(store.Activity)
	if !ok {
		return nil, newError(http.StatusNotImplemented, "not_implemented", "this storage keeps no sync history or search log")
	}
	return a, nil
}

func queryInt(r *http.Request, name string, def, max int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, badRequest("%s must be a positive whole number", name)
	}
	return min(n, max), nil
}

// sourceRuns is GET /v1/sources/{id}/runs: the source's last runs.
func (s *server) sourceRuns(w http.ResponseWriter, r *http.Request, c *caller) error {
	a, err := s.activity()
	if err != nil {
		return err
	}
	src, err := s.getSource(r.Context(), c.tenant, r.PathValue("id"))
	if err != nil {
		return err
	}
	limit, err := queryInt(r, "limit", 20, store.KeepSyncRuns)
	if err != nil {
		return err
	}
	runs, err := a.SyncRuns(r.Context(), c.tenant, src.ID, limit)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
	return nil
}

// listSearchLog is GET /v1/search-log?since=&limit=: recent searches,
// newest first.
func (s *server) listSearchLog(w http.ResponseWriter, r *http.Request, c *caller) error {
	a, err := s.activity()
	if err != nil {
		return err
	}
	since := time.Now().Add(-24 * time.Hour)
	if v := r.URL.Query().Get("since"); v != "" {
		at, err := engine.ParseTime("since", v)
		if err != nil {
			return badRequest("%s", err.Error())
		}
		since = time.Unix(at, 0)
	}
	limit, err := queryInt(r, "limit", 100, 1000)
	if err != nil {
		return err
	}
	entries, err := a.SearchLog(r.Context(), c.tenant, since, limit)
	if err != nil {
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"searches": entries, "logging": s.searchLog != nil})
	return nil
}

// sourceStatus is one source on the status page.
type sourceStatus struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Kind string `json:"kind"`
	// State is ok, syncing, failing, stale (no good sync for three
	// intervals) or never (not synced yet).
	State      string         `json:"state"`
	Documents  int64          `json:"documents"`
	LastSyncAt *time.Time     `json:"last_sync_at"`
	LagSeconds *int64         `json:"lag_seconds,omitempty"`
	LastError  string         `json:"last_error,omitempty"`
	LastRun    *store.SyncRun `json:"last_run,omitempty"`
	// LastPruneAt is when the source last finished a prune: a complete
	// listing of what its system has, removing what it no longer has.
	// LastPruneError says what its last prune could not list, and so left
	// as it was. Sources that do not prune (push) have neither.
	LastPruneAt    *time.Time `json:"last_prune_at,omitempty"`
	LastPruneError string     `json:"last_prune_error,omitempty"`
}

// pruneOf reads a source's prunes from its cursor, where its connector
// keeps them: when the last complete one ended, and the last one's error.
func pruneOf(src model.Source) (*time.Time, string) {
	p, ok := connector.PruneStatus(src.Cursor)
	if !ok {
		return nil, ""
	}
	if p.Last == 0 {
		return nil, p.Error
	}
	at := time.Unix(p.Last, 0).UTC()
	return &at, p.Error
}

// status is GET /v1/status: how each source and the index are doing, and
// how search has gone over the last day.
func (s *server) status(w http.ResponseWriter, r *http.Request, c *caller) error {
	ctx := r.Context()
	srcs, err := s.Engine.Store.ListSources(ctx, c.tenant)
	if err != nil {
		return err
	}
	counts, err := s.Engine.Store.DocumentCounts(ctx, c.tenant)
	if err != nil {
		return err
	}
	a, _ := s.Engine.Store.(store.Activity)
	interval := 15 * time.Minute
	if s.Runner != nil && s.Runner.Interval > 0 {
		interval = s.Runner.Interval
	}
	now := time.Now()
	out := make([]sourceStatus, 0, len(srcs))
	for _, src := range srcs {
		st := sourceStatus{ID: src.ID, Name: src.Name, Kind: src.Kind, Documents: counts[src.ID],
			LastSyncAt: src.LastSyncAt, LastError: src.LastError}
		st.LastPruneAt, st.LastPruneError = pruneOf(src)
		if src.LastSyncAt != nil {
			lag := int64(now.Sub(*src.LastSyncAt).Seconds())
			st.LagSeconds = &lag
		}
		switch {
		case src.Syncing:
			st.State = "syncing"
		case src.LastError != "":
			st.State = "failing"
		case src.LastSyncAt == nil:
			st.State = "never"
		case src.Kind != "push" && now.Sub(*src.LastSyncAt) > 3*interval:
			st.State = "stale"
		default:
			st.State = "ok"
		}
		if a != nil {
			if runs, err := a.SyncRuns(ctx, c.tenant, src.ID, 1); err == nil && len(runs) > 0 {
				st.LastRun = &runs[0]
			}
		}
		out = append(out, st)
	}
	index := map[string]any{"name": s.Engine.Index.Name()}
	resp := map[string]any{"sources": out, "index": index, "embedder": s.Engine.Embedder.Model()}
	if a != nil && s.searchLog != nil {
		total, empty, slow, err := a.SearchStats(ctx, c.tenant, now.Add(-24*time.Hour), 1000)
		if err != nil {
			return err
		}
		resp["searches_24h"] = map[string]int64{"total": total, "no_results": empty, "over_1s": slow}
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}
