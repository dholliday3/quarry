package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Pruning removes what a source deleted when the source does not say so
// itself: a connector lists every id the source has now (a slim listing,
// with no bodies or file downloads) and ends with Retain or RetainRange.
// docs/connectors.md ("Deletions and pruning") says what each connector
// prunes and how often.
//
// Two rules keep a prune from removing live documents, and the types here
// exist to make them hard to break:
//
//   - A scope (a channel, a repository, the whole source) is pruned only
//     from a listing that read every page of that scope without an error.
//     Listing gathers the ids and yields the Retain or RetainRange only
//     when Complete is called and nothing failed.
//   - A failed listing removes nothing in its scope. The failure is logged,
//     kept in PruneState for the status page, and the next prune tries
//     again; it never stops the source's normal sync.

// MaxPruneHours caps prune_hours: a year. It also keeps hours turned into
// a duration far from overflowing.
const MaxPruneHours = 24 * 365

// PruneRetry is how soon a prune that gave up before the end is tried
// again, when prune_hours is longer.
const PruneRetry = time.Hour

// PruneState is what a connector keeps in its cursor, under the key
// "prune", about its prunes. The schedule therefore survives restarts, and
// the status page reads it from the stored cursor (PruneStatus).
type PruneState struct {
	// Last is when the last complete prune ended (Unix seconds): every
	// scope was listed in full and what was gone was removed.
	Last int64 `json:"last,omitempty"`
	// Tried is when the last prune ended or gave up, complete or not.
	Tried int64 `json:"tried,omitempty"`
	// Aborted says the last prune gave up before the end, so it is tried
	// again after PruneRetry rather than a whole prune interval.
	Aborted bool `json:"aborted,omitempty"`
	// Error says why the last prune left something unpruned; empty when it
	// was complete.
	Error string `json:"error,omitempty"`
}

// Due says whether a prune should start now, given how often the source
// prunes (0: every run).
func (p PruneState) Due(now time.Time, every time.Duration) bool {
	last := max(p.Last, p.Tried)
	if last == 0 {
		return true
	}
	wait := every
	if p.Aborted && wait > PruneRetry {
		wait = PruneRetry
	}
	return now.Sub(time.Unix(last, 0)) >= wait
}

// Finish records a prune that went to the end. failures name the scopes
// that could not be listed in full and so were left as they were; with
// none, the prune was complete.
func (p *PruneState) Finish(now time.Time, failures []string) {
	p.Tried, p.Aborted = now.Unix(), false
	if len(failures) == 0 {
		p.Last, p.Error = now.Unix(), ""
		return
	}
	p.Error = joinFailures(failures)
}

// Scopes records a prune kept per scope, each on its own schedule (Slack's
// channels): last is when the scope listed longest ago was last listed in
// full (0 if one never was), and failures name those whose listing failed
// in this run.
func (p *PruneState) Scopes(now time.Time, last int64, failures []string) {
	p.Tried, p.Aborted, p.Last = now.Unix(), false, last
	p.Error = ""
	if len(failures) > 0 {
		p.Error = joinFailures(failures)
	}
}

// Abort records a prune that gave up before the end and removed nothing
// in what it had not finished.
func (p *PruneState) Abort(now time.Time, err error) {
	p.Tried, p.Aborted = now.Unix(), true
	p.Error = err.Error()
}

// maxPruneError bounds the error kept in a cursor and shown on the status
// page.
const maxPruneError = 1000

func joinFailures(failures []string) string {
	s := append([]string(nil), failures...)
	sort.Strings(s)
	out := strings.Join(s, "; ")
	if len(out) > maxPruneError {
		out = out[:maxPruneError] + "..."
	}
	return out
}

// PruneStatus reads the prune state a connector keeps in its cursor (a JSON
// object with a "prune" key). ok is false for a cursor that holds none,
// such as a push source's or one not synced yet.
func PruneStatus(cursor string) (p PruneState, ok bool) {
	if !strings.HasPrefix(strings.TrimSpace(cursor), "{") {
		return p, false
	}
	var c struct {
		Prune *PruneState `json:"prune"`
	}
	if json.Unmarshal([]byte(cursor), &c) != nil || c.Prune == nil || (c.Prune.Last == 0 && c.Prune.Tried == 0) {
		return p, false
	}
	return *c.Prune, true
}

// Listing gathers the ids a prune lists in one scope: the whole source
// (From and To empty) or the external ids in [From, To). Complete yields
// the event that removes the scope's other documents, and only when every
// page was read: after Fail, or for a listing never completed, there is
// none. A Listing lives as long as the prune; one spanning several batches
// is kept in memory by the connector between them, never in the cursor.
type Listing struct {
	From, To string
	ids      map[string]struct{}
	failed   error
	done     bool
}

// NewListing starts the listing of a scope; empty from and to mean the
// whole source.
func NewListing(from, to string) *Listing {
	return &Listing{From: from, To: to, ids: map[string]struct{}{}}
}

// Add records ids the source has now.
func (l *Listing) Add(ids ...string) {
	for _, id := range ids {
		l.ids[id] = struct{}{}
	}
}

// Has says whether id was listed.
func (l *Listing) Has(id string) bool {
	_, ok := l.ids[id]
	return ok
}

// Len is how many ids were listed.
func (l *Listing) Len() int { return len(l.ids) }

// Fail marks the listing incomplete: it will remove nothing.
func (l *Listing) Fail(err error) {
	if l.failed == nil {
		if err == nil {
			err = errors.New("listing failed")
		}
		l.failed = err
	}
}

// Err is why the listing failed, or nil.
func (l *Listing) Err() error { return l.failed }

// Complete ends a listing that read every page, and returns the event
// removing the documents in its scope it did not list. It returns nil, and
// removes nothing, for a listing that failed or was completed before.
func (l *Listing) Complete() Event {
	if l.failed != nil || l.done {
		return nil
	}
	l.done = true
	keep := make([]string, 0, len(l.ids))
	for id := range l.ids {
		keep = append(keep, id)
	}
	sort.Strings(keep)
	if l.From == "" && l.To == "" {
		return Retain{Keep: keep}
	}
	return RetainRange{From: l.From, To: l.To, Keep: keep}
}

// PruneEvery works out how often a source of kind prunes: the source's own
// prune_hours, else its older name (reconcile_hours, for kinds that had
// one), else the server's default for the kind (Env.PruneHours), else def
// hours. Hours run from 0 (every run) to MaxPruneHours.
func (e Env) PruneEvery(kind string, own, old *int, def int) (time.Duration, error) {
	hours := &def
	if d, ok := e.PruneHours[kind]; ok {
		hours = &d
	}
	switch {
	case own != nil:
		hours = own
		if old != nil && e.Log != nil {
			e.Log.Info("the source sets both prune_hours and reconcile_hours, its older name; using prune_hours",
				"prune_hours", *own, "reconcile_hours", *old)
		}
	case old != nil:
		hours = old
	}
	if *hours < 0 || *hours > MaxPruneHours {
		key := "prune_hours"
		if own == nil && old != nil {
			key = "reconcile_hours"
		}
		return 0, fmt.Errorf("%s must be from 0 to %d", key, MaxPruneHours)
	}
	return time.Duration(*hours) * time.Hour, nil
}
