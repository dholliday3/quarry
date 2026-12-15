package github

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

// runUntil drives one run until it ends or a batch fails, applying the
// batches that succeed, and returns the last saved cursor and the error.
func runUntil(t *testing.T, c *Connector, sink *conformance.Sink, cursor string) (string, error) {
	t.Helper()
	for range conformance.MaxBatches {
		b, err := c.NextBatch(context.Background(), cursor)
		if err != nil {
			return cursor, err
		}
		if _, err := sink.Apply("gh", b.Events); err != nil {
			t.Fatal(err)
		}
		cursor = b.Cursor
		if !b.More {
			return cursor, nil
		}
	}
	t.Fatal("the run did not end")
	return cursor, nil
}

func pruneOf(t *testing.T, cursor string) connector.PruneState {
	t.Helper()
	var st cursorState
	if err := json.Unmarshal([]byte(cursor), &st); err != nil {
		t.Fatal(err)
	}
	return st.Prune
}

// A prune runs when it is due, not on every run; prune_hours 0 prunes on
// every run; reconcile_hours, the older name, still sets the schedule.
func TestPruneSchedule(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	for _, c := range []struct {
		name   string
		config map[string]any
		every  bool
	}{
		{"prune_hours 6", map[string]any{"prune_hours": 6}, false},
		{"prune_hours 0", map[string]any{"prune_hours": 0}, true},
		{"reconcile_hours 0", map[string]any{"reconcile_hours": 0}, true},
		{"reconcile_hours 6", map[string]any{"reconcile_hours": 6}, false},
		{"server default", nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := newWorld(base)
			f.world = m.get
			gc := f.connector(t, c.config)
			sink := conformance.NewSink()
			_, cur := runAll(t, gc, sink, "")
			first := pruneOf(t, cur)
			if first.Last == 0 {
				t.Fatalf("the first run lists everything, so it prunes: %+v", first)
			}
			m.edit(func(w *world) { w.Repos[1].Issues = nil })
			_, cur = runAll(t, gc, sink, cur)
			_, kept := sink.Docs["gh"]["acme/web#1"]
			if c.every == kept {
				t.Errorf("prune every run %v, but the deleted issue kept %v", c.every, kept)
			}
			// Once prune_hours have passed, the next run prunes.
			gc.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
			_, cur = runAll(t, gc, sink, cur)
			if _, ok := sink.Docs["gh"]["acme/web#1"]; ok {
				t.Error("a due prune did not remove the deleted issue")
			}
			if p := pruneOf(t, cur); p.Last <= first.Last || p.Error != "" {
				t.Errorf("after the due prune: %+v", p)
			}
		})
	}
	f.world = m.get
	// The server's default applies to a source that sets none.
	raw, _ := json.Marshal(map[string]any{"token": f.token, "owner": "Acme", "api_url": f.srv.URL + "/"})
	c, err := New(raw, connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true, PruneHours: map[string]int{"github": 0}})
	if err != nil || c.(*Connector).prune != 0 {
		t.Fatalf("server default 0: %v %v", c.(*Connector).prune, err)
	}
}

// A cursor written before prune_hours keeps its schedule.
func TestPruneCursorFromBefore(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	var raw map[string]any
	json.Unmarshal([]byte(cur), &raw)
	delete(raw, "prune")
	raw["last_full"] = time.Now().Unix()
	old, _ := json.Marshal(raw)
	m.edit(func(w *world) { w.Repos[1].Issues = nil })
	_, cur = runAll(t, c, sink, string(old))
	if _, ok := sink.Docs["gh"]["acme/web#1"]; !ok {
		t.Error("a recent last_full still counts: no prune yet")
	}
	if p := pruneOf(t, cur); p.Last == 0 || strings.Contains(cur, "last_full") {
		t.Errorf("last_full moves to prune: %+v %s", p, cur)
	}
}

// A repository whose listing fails part way through a prune, with a 403 on
// a later page, keeps everything; the others are pruned, the prune's error
// names it, and the next prune lists it again.
func TestPruneLeavesARepositoryThatFailsAsItIs(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) {
		w.Repos[0].Issues = w.Repos[0].Issues[:4] // acme/api#5 deleted
		w.Repos[1].Issues = nil                   // acme/web#1 deleted
	})
	f.failList = func(r *http.Request) int {
		if strings.Contains(r.URL.Path, "/Api/") && r.URL.Query().Get("sort") == "created" && r.URL.Query().Get("page") == "2" {
			return http.StatusForbidden
		}
		return 0
	}
	before := pruneOf(t, cur)
	c.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
	_, cur = runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#5"]; !ok {
		t.Error("a repository whose listing failed lost a document")
	}
	if _, ok := sink.Docs["gh"]["acme/web#1"]; ok {
		t.Error("the other repositories were not pruned")
	}
	p := pruneOf(t, cur)
	if p.Last != before.Last || !strings.Contains(p.Error, "acme/api") || p.Tried == 0 {
		t.Errorf("prune state after a partial prune: %+v (before %+v)", p, before)
	}
	// Not due again until prune_hours have passed since it was tried.
	f.failList = nil
	_, cur = runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#5"]; !ok {
		t.Error("pruned again before it was due")
	}
	c.now = func() time.Time { return time.Now().Add(14 * time.Hour) }
	_, cur = runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#5"]; ok {
		t.Error("the next prune did not list the repository again")
	}
	if p := pruneOf(t, cur); p.Error != "" || p.Last <= before.Last {
		t.Errorf("after a complete prune: %+v", p)
	}
}

// A listing that keeps failing on a later page (a server error retried and
// given up on) or a rate limit waited out too long fails the run: nothing
// in the repository is removed, and the next run goes on from the page
// that failed and finishes the prune.
func TestPruneThatGivesUpRemovesNothing(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusTooManyRequests} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			base := time.Now().Unix() - 3600
			m := newWorld(base)
			f := newFake(t, m.get)
			c := f.connector(t, map[string]any{"repos": []string{"api"}})
			c.sleep = func(context.Context, time.Duration) error { return nil }
			sink := conformance.NewSink()
			_, cur := runAll(t, c, sink, "")
			m.edit(func(w *world) { w.Repos[0].Issues = w.Repos[0].Issues[1:] }) // acme/api#1 deleted
			f.failList = func(r *http.Request) int {
				if r.URL.Query().Get("sort") == "created" && r.URL.Query().Get("page") == "2" {
					return code
				}
				return 0
			}
			c.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
			cur, err := runUntil(t, c, sink, cur)
			if err == nil {
				t.Fatal("a listing that keeps failing must fail the run")
			}
			if !slices.Contains(docIDs(sink), "acme/api#1") {
				t.Fatalf("an incomplete listing removed a document: %v", docIDs(sink))
			}
			// The next run builds its connector afresh, as the server does.
			f.failList = nil
			c = f.connector(t, map[string]any{"repos": []string{"api"}})
			c.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
			if _, err := runUntil(t, c, sink, cur); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(docIDs(sink), "acme/api#1") {
				t.Errorf("the prune was not finished by the next run: %v", docIDs(sink))
			}
		})
	}
}
