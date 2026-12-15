package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

const day = int64(86400)

// oldWorld is one channel, #ops, holding 24 messages a month old, a thread
// three weeks old, and one recent message; and a second channel, #dev,
// with one old message.
func oldWorld(base int64) *world {
	w := &world{
		TeamID: "T1", URL: "https://acme.slack.com/",
		Users: []fakeUser{{ID: "U1", Name: "ana", Email: "ana@acme.com", RealName: "Ana"}},
		Channels: []fakeChannel{
			{ID: "C_DEV", Name: "dev", Member: true},
			{ID: "C_OPS", Name: "ops", Member: true},
		},
		Messages: map[string][]fakeMsg{
			"C_DEV": {{TS: ts(base, -40*day), User: "U1", Text: "dev note gannet"}, {TS: ts(base, -60), User: "U1", Text: "dev today"}},
		},
	}
	for i := range 24 {
		w.Messages["C_OPS"] = append(w.Messages["C_OPS"], fakeMsg{TS: ts(base, -30*day+int64(i)*60), User: "U1", Text: fmt.Sprintf("old note %02d", i)})
	}
	w.Messages["C_OPS"] = append(w.Messages["C_OPS"],
		fakeMsg{TS: ts(base, -20*day), User: "U1", Text: "old thread about the plover", Replies: []fakeMsg{{TS: ts(base, -20*day+60), User: "U1", Text: "first reply"}}},
		fakeMsg{TS: ts(base, -60), User: "U1", Text: "today in ops"})
	return w
}

func has(s *conformance.Sink, text string) bool { return find(s, text) != nil }

func pruneState(t *testing.T, cur string) cursorState {
	t.Helper()
	var st cursorState
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

// A message older than the lookback window, deleted at Slack, is removed by
// the next prune and not before; the prune lists a large channel over
// several batches, and is not run again until it is due.
func TestPruneRemovesOldDeletedMessages(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	if s.Count() != 28 {
		t.Fatalf("%d documents", s.Count())
	}
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	sh.w.Messages["C_OPS"] = append(append([]fakeMsg{}, ops[1:23]...), ops[24:]...) // old notes 00 and 23 deleted
	fake.mu.Unlock()

	st, cur, _ := s.Run(t, c, "slack", cur)
	if st.Deleted != 0 || !has(s, "old note 00") || !has(s, "old note 23") {
		t.Errorf("deleted before the prune was due: %+v", st)
	}
	// A week on, the prune is due.
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	st, cur, batches := s.Run(t, c, "slack", cur)
	if st.Deleted != 2 || has(s, "old note 00") || has(s, "old note 23") || s.Count() != 26 {
		t.Errorf("after the prune: %+v, %d left", st, s.Count())
	}
	if st.Upserted != 0 {
		t.Errorf("a prune re-read unchanged threads: %+v", st)
	}
	// Directory, two channel reads, then #ops's 23 old threads over three
	// batches of five pages of two, and #dev's in one.
	if batches != 7 {
		t.Errorf("%d batches", batches)
	}
	p := pruneState(t, cur)
	if len(p.Prunes) != 0 || p.Prune.Error != "" || p.Prune.Last != c.now().Unix() || p.Checked["C_OPS"] != c.now().Unix() {
		t.Errorf("prune state after a complete prune: %+v %v", p.Prune, p.Checked)
	}
	status, ok := connector.PruneStatus(cur)
	if !ok || status.Last != p.Prune.Last {
		t.Errorf("status %+v %v", status, ok)
	}
	// Not due again for a week.
	before := fake.count("conversations.history")
	_, _, batches = s.Run(t, c, "slack", cur)
	if batches != 3 || fake.count("conversations.history") != before+2 {
		t.Errorf("pruned again before it was due: %d batches, %d history calls", batches, fake.count("conversations.history")-before)
	}
}

// Threads edited or replied to after they left the lookback window are
// read again by the prune; unchanged ones are not.
func TestPruneRereadsChangedThreads(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	later := time.Now().Unix() + 5
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	ops[5].Text, ops[5].Edited = "old note 05, edited to mention the avocet", fmt.Sprintf("%d.000200", later)
	ops[24].Replies = append(ops[24].Replies, fakeMsg{TS: fmt.Sprintf("%d.000300", later), User: "U1", Text: "a late reply about the dunlin"})
	fake.mu.Unlock()
	repliesBefore := fake.count("conversations.replies")
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	st, _, _ := s.Run(t, c, "slack", cur)
	if !has(s, "avocet") {
		t.Error("an edited old message was not read again")
	}
	if d := find(s, "plover"); d == nil || !strings.Contains(d.Text, "dunlin") {
		t.Errorf("an old thread with a new reply was not read again: %+v", d)
	}
	if st.Upserted != 2 || st.Deleted != 0 {
		t.Errorf("only the two changed threads are upserted: %+v", st)
	}
	// The changed thread's three messages, two to a page; no other thread.
	if got := fake.count("conversations.replies") - repliesBefore; got != 2 {
		t.Errorf("%d replies calls: only the changed thread is read", got)
	}
}

// A prune whose listing fails part way (here, the second stretch of #ops)
// removes nothing from what it did not list in full; other channels are
// pruned, the prune's error names the channel, and the next run lists it
// again and finishes.
func TestPruneFailingPartWayRemovesNothingUnlisted(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	sh.w.Messages["C_OPS"] = append(append([]fakeMsg{}, ops[1:23]...), ops[24:]...) // 00 (listed last) and 23 (first) deleted
	sh.w.Messages["C_DEV"] = sh.w.Messages["C_DEV"][1:]
	fake.mu.Unlock()
	var opsPrunes atomic.Int64
	fake.failHistory = func(r *http.Request) string {
		if r.FormValue("channel") == "C_OPS" && r.FormValue("latest") != "" && opsPrunes.Add(1) > 5 {
			return "internal_error"
		}
		return ""
	}
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	_, cur, _ = s.Run(t, c, "slack", cur)
	if !has(s, "old note 00") {
		t.Error("a message in a stretch that failed to list was removed")
	}
	if has(s, "old note 23") || has(s, "gannet") {
		t.Error("what was listed in full was not pruned")
	}
	p := pruneState(t, cur)
	if !strings.Contains(p.Prune.Error, "C_OPS") || !strings.Contains(p.Prune.Error, "internal_error") || p.Checked["C_OPS"] == c.now().Unix() ||
		p.Checked["C_DEV"] != c.now().Unix() {
		t.Errorf("prune state: %+v %v", p.Prune, p.Checked)
	}
	if status, ok := connector.PruneStatus(cur); !ok || status.Error == "" || status.Last == c.now().Unix() {
		t.Errorf("status %+v", status)
	}
	// The next run, minutes later, leaves #ops alone: a failed channel
	// waits PruneRetry, so it is not listed again on every run.
	fake.failHistory = nil
	pruneCalls := func() int64 { return opsPrunes.Load() }
	before := pruneCalls()
	fake.failHistory = func(r *http.Request) string {
		if r.FormValue("channel") == "C_OPS" && r.FormValue("latest") != "" {
			opsPrunes.Add(1)
		}
		return ""
	}
	_, cur, _ = s.Run(t, c, "slack", cur)
	if pruneCalls() != before || !has(s, "old note 00") {
		t.Errorf("a failed channel was listed again before its backoff: %d calls", pruneCalls()-before)
	}
	// An hour on, #ops is tried again, from the stretch that failed, and
	// only #ops.
	hour := week.Add(connector.PruneRetry)
	c.now = func() time.Time { return hour }
	_, cur, _ = s.Run(t, c, "slack", cur)
	if has(s, "old note 00") || s.Count() != 25 {
		t.Errorf("the next run did not finish the prune: %d left", s.Count())
	}
	if got := pruneCalls() - before; got != 7 {
		t.Errorf("the retry made %d history calls; it should go on from the stretch that failed (7 pages of two)", got)
	}
	// The channel's listing that ended now began when its prune started.
	if p := pruneState(t, cur); p.Prune.Error != "" || p.Prune.Last != week.Unix() || p.Checked["C_OPS"] != week.Unix() {
		t.Errorf("prune state after the retry: %+v", p.Prune)
	}
}

// A channel whose history stays rate limited past the client's retries,
// or that the bot can no longer read mid-run, keeps everything; the bot's
// leaving is acted on by the next run's directory, which removes the
// channel whole.
func TestPruneOfAnUnreadableChannel(t *testing.T) {
	for _, code := range []string{"ratelimited", "not_in_channel"} {
		t.Run(code, func(t *testing.T) {
			base := time.Now().Unix()
			sh := &shared{oldWorld(base)}
			fake := newFake(t, sh.get)
			c := fake.connector(t, nil)
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, c, "slack", "")
			fake.mu.Lock()
			sh.w.Messages["C_OPS"] = sh.w.Messages["C_OPS"][1:]
			sh.w.Messages["C_DEV"] = sh.w.Messages["C_DEV"][1:]
			fake.mu.Unlock()
			fake.failHistory = func(r *http.Request) string {
				if r.FormValue("channel") == "C_OPS" && r.FormValue("latest") != "" {
					return code
				}
				return ""
			}
			week := time.Now().Add(8 * 24 * time.Hour)
			c.now = func() time.Time { return week }
			_, cur, _ = s.Run(t, c, "slack", cur)
			if !has(s, "old note 00") || has(s, "gannet") {
				t.Errorf("after a failed prune of #ops: 00 kept %v, #dev pruned %v", has(s, "old note 00"), !has(s, "gannet"))
			}
			if p := pruneState(t, cur); !strings.Contains(p.Prune.Error, "C_OPS") {
				t.Errorf("prune error %q", p.Prune.Error)
			}
			if code == "not_in_channel" {
				fake.mu.Lock()
				sh.w.Channels[1].Member = false
				fake.mu.Unlock()
				s.Run(t, c, "slack", cur)
				if find(s, "today in ops") != nil || find(s, "old note") != nil {
					t.Error("the channel the bot left was not removed whole")
				}
			}
		})
	}
}

// prune_hours 0 prunes every run; the server's default applies to a
// source that sets none, and the source's own value wins.
func TestPruneHoursSchedule(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	for _, c := range []struct {
		name  string
		cfg   map[string]any
		env   map[string]int
		every bool
	}{
		{"default", nil, nil, false},
		{"prune_hours 0", map[string]any{"prune_hours": 0}, nil, true},
		{"server default 0", nil, map[string]int{"slack": 0}, true},
		{"own value wins", map[string]any{"prune_hours": 24}, map[string]int{"slack": 0}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			sh.w = oldWorld(base)
			cfg := map[string]any{"token": fake.token, "api_base": fake.srv.URL + "/api", "include_private": true}
			for k, v := range c.cfg {
				cfg[k] = v
			}
			raw, _ := json.Marshal(cfg)
			built, err := New(raw, connector.Env{HTTP: fake.srv.Client(), AllowCustomEndpoints: true, PruneHours: c.env})
			if err != nil {
				t.Fatal(err)
			}
			conn := built.(*Connector)
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, conn, "slack", "")
			fake.mu.Lock()
			sh.w.Messages["C_OPS"] = sh.w.Messages["C_OPS"][1:]
			fake.mu.Unlock()
			s.Run(t, conn, "slack", cur)
			if has(s, "old note 00") == c.every {
				t.Errorf("pruned every run: %v, want %v", !has(s, "old note 00"), c.every)
			}
		})
	}
	if _, err := New(json.RawMessage(`{"token":"x","prune_hours":8761}`), connector.Env{}); err == nil {
		t.Error("prune_hours past a year is refused")
	}
}

// The conformance scenario holds with a prune on every run.
func TestConformancePruningEveryRun(t *testing.T) {
	base := time.Now().Unix() - 3600
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			fake := newFake(t, func() *world {
				m.Lock()
				defer m.Unlock()
				return modelWorld(m, base)
			})
			return []connector.Connector{fake.connector(t, map[string]any{"prune_hours": 0})}
		},
	})
}

// An empty history page that still carries a cursor is not the end of the
// listing: the prune goes on, and removes only what is gone. Empty pages
// that do not get further fail the listing, removing nothing.
func TestPruneEmptyPageWithACursorIsNotTheEnd(t *testing.T) {
	for _, stuck := range []bool{false, true} {
		t.Run(fmt.Sprintf("stuck=%v", stuck), func(t *testing.T) {
			base := time.Now().Unix()
			sh := &shared{oldWorld(base)}
			fake := newFake(t, sh.get)
			c := fake.connector(t, nil)
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, c, "slack", "")
			fake.mu.Lock()
			ops := sh.w.Messages["C_OPS"]
			sh.w.Messages["C_OPS"] = append(append([]fakeMsg{}, ops[1:23]...), ops[24:]...) // 00 and 23 deleted
			fake.mu.Unlock()
			fake.emptyHistory = func(r *http.Request) (string, bool) {
				if r.FormValue("channel") != "C_OPS" || r.FormValue("latest") == "" {
					return "", false
				}
				switch cursor := r.FormValue("cursor"); {
				case stuck && (cursor == "" || cursor == "again"):
					return "again", true // the same cursor, over and over
				case cursor == "":
					return "0", true // an empty first page, then the listing from its start
				}
				return "", false
			}
			week := time.Now().Add(8 * 24 * time.Hour)
			c.now = func() time.Time { return week }
			_, cur, _ = s.Run(t, c, "slack", cur)
			p := pruneState(t, cur)
			if stuck {
				if !has(s, "old note 01") || !has(s, "old note 00") || !strings.Contains(p.Prune.Error, "C_OPS") {
					t.Errorf("a listing stuck on empty pages removed threads (%d left) or was not reported: %q", s.Count(), p.Prune.Error)
				}
				return
			}
			if has(s, "old note 00") || has(s, "old note 23") || !has(s, "old note 01") || !has(s, "plover") || s.Count() != 26 {
				t.Errorf("after a prune whose first page was empty: %d left", s.Count())
			}
			if p.Prune.Error != "" || len(p.Prunes) != 0 {
				t.Errorf("prune state %+v, %d prunes left", p.Prune, len(p.Prunes))
			}
		})
	}
}

// A thread whose re-read fails does not stop its channel's prune: what was
// deleted is removed, the thread is left as it was, and the next prune
// reads it again.
func TestPruneRereadFailureKeepsTheChannelsPrune(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	later := time.Now().Unix() + 5
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	ops[24].Replies = append(ops[24].Replies, fakeMsg{TS: fmt.Sprintf("%d.000300", later), User: "U1", Text: "a late reply about the dunlin"})
	sh.w.Messages["C_OPS"] = ops[1:] // old note 00 deleted
	fake.mu.Unlock()
	fake.failReplies = func(r *http.Request) string { return "internal_error" }
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	st, cur, _ := s.Run(t, c, "slack", cur)
	if has(s, "old note 00") || st.Deleted != 1 {
		t.Errorf("a failed re-read stopped the channel's prune: %+v", st)
	}
	if has(s, "dunlin") {
		t.Error("the thread whose re-read failed changed")
	}
	p := pruneState(t, cur)
	if p.Prune.Error != "" || len(p.Prunes) != 0 || p.Checked["C_OPS"] != week.Unix() {
		t.Errorf("prune state %+v, %d prunes left, checked %v", p.Prune, len(p.Prunes), p.Checked)
	}
	// The next prune, a week on, reads it again though it changed before
	// that prune's start.
	fake.failReplies = nil
	twoWeeks := week.Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return twoWeeks }
	_, cur, _ = s.Run(t, c, "slack", cur)
	if d := find(s, "plover"); d == nil || !strings.Contains(d.Text, "dunlin") {
		t.Errorf("the next prune did not read the thread again: %+v", d)
	}
	if p := pruneState(t, cur); len(p.Stale) != 0 {
		t.Errorf("stale %v after the thread was read", p.Stale)
	}
}

// A run spends at most its prune budget; the prunes left go on in the next
// runs, after the directory and the channels' new messages.
func TestPruneWorkIsBoundedPerRun(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	c.pruneCalls = 4
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	sh.w.Messages["C_OPS"] = append(append([]fakeMsg{}, ops[1:23]...), ops[24:]...) // 00 and 23 deleted
	sh.w.Messages["C_DEV"] = sh.w.Messages["C_DEV"][1:]                             // the gannet note
	fake.mu.Unlock()
	var pruneCalls atomic.Int64
	fake.failHistory = func(r *http.Request) string {
		if r.FormValue("latest") != "" {
			pruneCalls.Add(1)
		}
		return ""
	}
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	_, cur, _ = s.Run(t, c, "slack", cur)
	if got := pruneCalls.Load(); got != 4 {
		t.Errorf("the first run made %d prune calls, want its budget of 4", got)
	}
	if p := pruneState(t, cur); len(p.Prunes) == 0 || p.Budget != 0 {
		t.Fatalf("no prune left for the next runs: %+v", p)
	}
	if has(s, "old note 00") == false {
		t.Error("the end of a channel not yet listed was pruned")
	}
	runs := 1
	for ; runs < 10 && len(pruneState(t, cur).Prunes) > 0; runs++ {
		fake.mu.Lock()
		sh.w.Messages["C_DEV"] = append(sh.w.Messages["C_DEV"], fakeMsg{TS: fmt.Sprintf("%d.%06d", week.Unix()-30, runs), User: "U1", Text: fmt.Sprintf("dev news %d", runs)})
		fake.mu.Unlock()
		before := pruneCalls.Load()
		_, cur, _ = s.Run(t, c, "slack", cur)
		if !has(s, fmt.Sprintf("dev news %d", runs)) {
			t.Errorf("run %d did not read the new message", runs)
		}
		if got := pruneCalls.Load() - before; got > 4 {
			t.Errorf("run %d made %d prune calls", runs, got)
		}
	}
	if has(s, "old note 00") || has(s, "old note 23") || has(s, "gannet") || runs < 3 {
		t.Errorf("after %d runs the prunes did not finish", runs)
	}
	if p := pruneState(t, cur); p.Prune.Error != "" || p.Checked["C_OPS"] != week.Unix() {
		t.Errorf("prune state %+v %v", p.Prune, p.Checked)
	}
}

// Channels read for the first time together, and channels with no prune
// schedule yet (after an upgrade), come due spread over the interval, not
// all at once.
func TestPruneSchedulesAreSpread(t *testing.T) {
	base := time.Now().Unix()
	w := &world{TeamID: "T1", URL: "https://acme.slack.com/", Users: []fakeUser{{ID: "U1", Name: "ana", Email: "ana@acme.com"}},
		Messages: map[string][]fakeMsg{}}
	for i := range 30 {
		id := fmt.Sprintf("C%03d", i)
		w.Channels = append(w.Channels, fakeChannel{ID: id, Name: fmt.Sprintf("c%d", i), Member: true})
		w.Messages[id] = []fakeMsg{{TS: ts(base, -30*day), User: "U1", Text: "old " + id}}
	}
	fake := newFake(t, func() *world { return w })
	pruned := func(c *Connector, cur string) (int, string) {
		s := conformance.NewSink()
		before := fake.count("conversations.history")
		_, cur, _ = s.Run(t, c, "slack", cur)
		// One history call per channel read; the rest are prunes.
		return fake.count("conversations.history") - before - 30, cur
	}
	for _, upgrade := range []bool{false, true} {
		t.Run(fmt.Sprintf("upgrade=%v", upgrade), func(t *testing.T) {
			c := fake.connector(t, nil)
			_, cur, _ := conformance.NewSink().Run(t, c, "slack", "")
			if upgrade {
				// A cursor from before prunes: no schedule, no listing time.
				var raw map[string]any
				_ = json.Unmarshal([]byte(cur), &raw)
				delete(raw, "sched")
				delete(raw, "checked")
				out, _ := json.Marshal(raw)
				cur = string(out)
				if n, next := pruned(c, cur); n != 0 {
					t.Errorf("%d channels pruned at once after the upgrade", n)
				} else {
					cur = next
				}
			}
			half := time.Now().Add(84 * time.Hour)
			c.now = func() time.Time { return half }
			n, cur := pruned(c, cur)
			if n < 5 || n > 25 {
				t.Errorf("half a week on, %d of 30 channels were pruned; want about half", n)
			}
			full := time.Now().Add(169 * time.Hour)
			c.now = func() time.Time { return full }
			if m, _ := pruned(c, cur); n+m != 30 {
				t.Errorf("a week on, %d more channels were pruned; want the other %d", m, 30-n)
			}
		})
	}
}

// A prune taken up again after its run was interrupted checks the channel
// first: one made private meanwhile is not re-read with its old, public
// ACL; the next run reads it again in full.
func TestResumedPruneChecksTheChannelsPrivacy(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{oldWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	edited := time.Now().Unix() + 5
	fake.mu.Lock()
	ops := sh.w.Messages["C_OPS"]
	ops[5].Text, ops[5].Edited = "old note 05, edited to mention the avocet", fmt.Sprintf("%d.000200", edited)
	fake.mu.Unlock()
	week := time.Now().Add(8 * 24 * time.Hour)
	c.now = func() time.Time { return week }
	// Batches until #ops's prune has listed its first stretch, then stop.
	first := ""
	for range 10 {
		b, err := c.NextBatch(context.Background(), cur)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply("slack", b.Events); err != nil {
			t.Fatal(err)
		}
		cur = b.Cursor
		p := pruneState(t, cur)
		if len(p.Prunes) > 0 && p.Prunes[len(p.Prunes)-1].Channel.ID == "C_OPS" {
			if upper := p.Prunes[len(p.Prunes)-1].Upper; first == "" {
				first = upper
			} else if upper != first {
				break
			}
		}
	}
	if p := pruneState(t, cur); len(p.Prunes) != 1 || p.Prunes[0].Channel.ID != "C_OPS" || p.Prunes[0].Upper == first {
		t.Fatalf("not part way through #ops's prune: %+v", p.Prunes)
	}
	fake.mu.Lock()
	sh.w.Channels[1].Private = true
	sh.w.Channels[1].Members = []string{"U1"}
	fake.mu.Unlock()
	again := fake.connector(t, nil)
	resumed := week.Add(30 * time.Minute)
	again.now = func() time.Time { return resumed }
	for more := true; more; {
		b, err := again.NextBatch(context.Background(), cur)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range b.Events {
			if u, ok := ev.(connector.Upsert); ok && strings.Contains(u.Doc.Text, "avocet") {
				t.Errorf("a thread was re-read with its channel's old ACL %v", u.Doc.ACL)
			}
		}
		if _, err := s.Apply("slack", b.Events); err != nil {
			t.Fatal(err)
		}
		cur, more = b.Cursor, b.More
	}
	if p := pruneState(t, cur); len(p.Prunes) != 0 {
		t.Errorf("the prune of a channel made private was kept: %+v", p.Prunes)
	}
	// The next run reads the channel again in full, as private.
	s.Run(t, again, "slack", cur)
	if d := find(s, "avocet"); d == nil || strings.Join(d.ACL, ",") != ChannelGroup("C_OPS") {
		t.Errorf("after the next run: %+v", d)
	}
}
