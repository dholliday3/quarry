package intercom

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

func pruneOf(t *testing.T, cursor string) connector.PruneState {
	t.Helper()
	p, _ := connector.PruneStatus(cursor)
	return p
}

// A prune of conversations runs when due, not every run; prune_hours 0
// prunes on every run, under either name.
func TestPruneSchedule(t *testing.T) {
	for _, c := range []struct {
		name   string
		config map[string]any
		every  bool
	}{
		{"default", nil, false},
		{"prune_hours 0", map[string]any{"prune_hours": 0}, true},
		{"reconcile_hours 0", map[string]any{"reconcile_hours": 0}, true},
		{"both", map[string]any{"prune_hours": 24, "reconcile_hours": 0}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := time.Now().Unix() - 3600
			m := newWorld(base)
			f := newFake(t, m.get)
			ic := f.connector(t, c.config)
			sink := conformance.NewSink()
			_, cur := runAll(t, ic, sink, "")
			_, cur = runAll(t, ic, sink, cur)
			m.edit(func(w *world) { w.Convs = w.Convs[1:] })
			_, cur = runAll(t, ic, sink, cur)
			if gone := doc(sink, "1") == nil; gone != c.every {
				t.Errorf("pruned every run: %v, want %v", gone, c.every)
			}
			ic.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
			_, cur = runAll(t, ic, sink, cur)
			if doc(sink, "1") != nil {
				t.Error("a due prune left the deleted conversation")
			}
			if p := pruneOf(t, cur); p.Last == 0 || p.Error != "" {
				t.Errorf("prune state %+v", p)
			}
		})
	}
}

// A conversation listing that fails part way removes conversations only
// from the creation-time ranges it listed in full; the run fails, and the
// next run goes on from the page that failed and removes the rest.
func TestPruneFailingPartWay(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"prune_hours": 0, "articles": false})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) { w.Convs = w.Convs[1:4] }) // 1 and 5 deleted
	f.failSearch = func(body map[string]any) int {
		srt, _ := body["sort"].(map[string]any)
		pg, _ := body["pagination"].(map[string]any)
		if srt["field"] == "created_at" && pg["starting_after"] != nil {
			return http.StatusBadGateway
		}
		return 0
	}
	var err error
	for range 20 {
		var b connector.Batch
		if b, err = c.NextBatch(context.Background(), cur); err != nil {
			break
		}
		if _, aerr := sink.Apply("ic", b.Events); aerr != nil {
			t.Fatal(aerr)
		}
		cur = b.Cursor
	}
	if err == nil {
		t.Fatal("a listing that keeps failing fails the run")
	}
	if doc(sink, "1") != nil {
		t.Error("the range listed in full was not pruned")
	}
	if doc(sink, "5") == nil {
		t.Error("a conversation past the failed page was removed")
	}
	f.failSearch = nil
	runAll(t, c, sink, cur)
	if doc(sink, "5") != nil || len(ids(sink)) != 3 {
		t.Errorf("the next run did not finish the prune: %v", ids(sink))
	}
}

// An empty listing removes nothing, and the prune's error says so.
func TestEmptyListingIsAPruneError(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"prune_hours": 0})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	last := pruneOf(t, cur).Last
	m.edit(func(w *world) { w.Convs = nil })
	_, cur = runAll(t, c, sink, cur)
	p := pruneOf(t, cur)
	if len(ids(sink)) != 7 || !strings.Contains(p.Error, "no conversations were listed") || p.Last != last {
		t.Errorf("after an empty listing: %v %+v", ids(sink), p)
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal([]byte(cur), &raw) != nil || raw["last_full"] != nil {
		t.Errorf("cursor %s", cur)
	}
}
