package connector

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPruneSchedule(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	var p PruneState
	if !p.Due(now, 24*time.Hour) {
		t.Error("a source never pruned is due")
	}
	p.Finish(now, nil)
	if p.Last != now.Unix() || p.Tried != now.Unix() || p.Error != "" || p.Aborted {
		t.Errorf("complete: %+v", p)
	}
	if p.Due(now.Add(23*time.Hour), 24*time.Hour) || !p.Due(now.Add(24*time.Hour), 24*time.Hour) {
		t.Error("due once prune_hours have passed, not before")
	}
	if !p.Due(now, 0) {
		t.Error("prune_hours 0 prunes every run")
	}

	// A prune that left a scope out ends: the scope is tried at the next
	// prune, and Last stays at the last complete one.
	later := now.Add(30 * time.Hour)
	p.Finish(later, []string{"repo b: 403", "repo a: 500"})
	if p.Last != now.Unix() || p.Tried != later.Unix() || p.Error != "repo a: 500; repo b: 403" || p.Aborted {
		t.Errorf("partial: %+v", p)
	}
	if p.Due(later.Add(2*time.Hour), 24*time.Hour) {
		t.Error("a prune that went to the end waits a full interval")
	}

	// One that gave up is tried again within PruneRetry.
	p.Abort(later, errors.New("user b: files.list: 500"))
	if !p.Aborted || p.Tried != later.Unix() || p.Last != now.Unix() || !strings.Contains(p.Error, "files.list") {
		t.Errorf("aborted: %+v", p)
	}
	if p.Due(later.Add(PruneRetry-time.Minute), 24*time.Hour) || !p.Due(later.Add(PruneRetry), 24*time.Hour) {
		t.Error("an aborted prune is retried after PruneRetry")
	}
	if p.Due(later.Add(10*time.Minute), 30*time.Minute) || !p.Due(later.Add(30*time.Minute), 30*time.Minute) {
		t.Error("an interval shorter than PruneRetry applies")
	}
	p.Finish(later.Add(time.Hour), nil)
	if p.Aborted || p.Error != "" || p.Last != later.Add(time.Hour).Unix() {
		t.Errorf("complete again: %+v", p)
	}

	long := make([]string, 200)
	for i := range long {
		long[i] = strings.Repeat("x", 20)
	}
	p.Finish(now, long)
	if len(p.Error) > maxPruneError+3 {
		t.Errorf("error of %d bytes", len(p.Error))
	}
}

func TestPruneStatus(t *testing.T) {
	for _, cur := range []string{"", "not json", "{}", `{"prune":{}}`, `{"prune":null}`, `["prune"]`, `{"prune":"x"}`} {
		if _, ok := PruneStatus(cur); ok {
			t.Errorf("%q has no prune state", cur)
		}
	}
	b, _ := json.Marshal(map[string]any{"since": 3, "prune": PruneState{Last: 5, Tried: 9, Error: "channel C1: ratelimited"}})
	p, ok := PruneStatus(string(b))
	if !ok || p.Last != 5 || p.Tried != 9 || p.Error != "channel C1: ratelimited" {
		t.Errorf("%+v %v", p, ok)
	}
}

// A listing yields its Retain or RetainRange only when it read every page:
// once it failed, it removes nothing, and it yields its event once.
func TestListingGuard(t *testing.T) {
	l := NewListing("", "")
	l.Add("b", "a", "b")
	if !l.Has("a") || l.Has("c") || l.Len() != 2 {
		t.Errorf("listing %v", l.ids)
	}
	if got := l.Complete(); !reflect.DeepEqual(got, Retain{Keep: []string{"a", "b"}}) {
		t.Errorf("complete whole-source listing: %#v", got)
	}
	if got := l.Complete(); got != nil {
		t.Errorf("a listing completes once: %#v", got)
	}

	r := NewListing("C1/", "C1/~")
	r.Add("C1/2")
	if got := r.Complete(); !reflect.DeepEqual(got, RetainRange{From: "C1/", To: "C1/~", Keep: []string{"C1/2"}}) {
		t.Errorf("range: %#v", got)
	}

	f := NewListing("", "")
	f.Add("a")
	f.Fail(errors.New("page 3: 503"))
	f.Fail(errors.New("later"))
	f.Add("b")
	if f.Complete() != nil || f.Err().Error() != "page 3: 503" {
		t.Errorf("a failed listing removes nothing: %v", f.Err())
	}
	var n Listing
	n.ids = map[string]struct{}{}
	n.Fail(nil)
	if n.Err() == nil || n.Complete() != nil {
		t.Error("Fail(nil) still fails the listing")
	}

	// An empty but complete listing is the source saying it has nothing:
	// it removes everything in its scope.
	if got := NewListing("", "").Complete(); !reflect.DeepEqual(got, Retain{Keep: []string{}}) {
		t.Errorf("empty listing: %#v", got)
	}
}

func TestPruneEvery(t *testing.T) {
	i := func(n int) *int { return &n }
	env := Env{PruneHours: map[string]int{"slack": 12}}
	for _, c := range []struct {
		name       string
		env        Env
		own, old   *int
		want       time.Duration
		bad        string
		kind       string
		defaultHrs int
	}{
		{name: "connector default", env: Env{}, kind: "slack", defaultHrs: 168, want: 168 * time.Hour},
		{name: "server default", env: env, kind: "slack", defaultHrs: 168, want: 12 * time.Hour},
		{name: "other kind", env: env, kind: "github", defaultHrs: 6, want: 6 * time.Hour},
		{name: "own", env: env, kind: "slack", own: i(0), want: 0},
		{name: "older name", env: env, kind: "github", old: i(3), want: 3 * time.Hour},
		{name: "both", env: env, kind: "github", own: i(2), old: i(9), want: 2 * time.Hour},
		{name: "too many", env: env, kind: "slack", own: i(MaxPruneHours + 1), bad: "prune_hours must be from 0 to 8760"},
		{name: "negative older", env: env, kind: "github", old: i(-1), bad: "reconcile_hours must be"},
		{name: "a year", env: env, kind: "slack", own: i(MaxPruneHours), want: MaxPruneHours * time.Hour},
	} {
		got, err := c.env.PruneEvery(c.kind, c.own, c.old, c.defaultHrs)
		if c.bad != "" {
			if err == nil || !strings.Contains(err.Error(), c.bad) {
				t.Errorf("%s: %v, want an error about %q", c.name, err, c.bad)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: %v %v, want %v", c.name, got, err, c.want)
		}
	}
}
