// Package conformance checks a connector against the contract in
// docs/connectors.md, with no database: events are applied to an in-memory
// Sink with the semantics of engine.Apply and store.Retain.
//
// Run plays one scenario against a fake of the connector's source system
// that serves a shared Model: a full sync, a sync with nothing new, an edit
// and a new document (with every batch applied twice, as after a crash
// between applying a batch and saving its cursor), a permission change, a
// team membership change and a deletion. After each step it checks, as
// each of four people, who can read the document that holds a word only it
// holds, against who may open it in the model. It also checks that
//
//   - every event is well formed and every ACL is normalized;
//   - a sync with nothing changed changes nothing;
//   - a fresh full run ends in the same state as the incremental runs, so a
//     saved cursor resumes to the same place;
//   - a deleted document is removed;
//   - Fetch, when the connector implements connector.Fetcher, returns the
//     same title, text and ACL as sync, and ErrGone for a deleted document;
//   - one part of the source that fails for good (Case.Break) keeps what was
//     indexed of it, and holds up nothing else: the other documents, their
//     permissions and the memberships still follow the source.
//
// A connector's own _test.go file calls Run with a Case.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/connector"
)

// Case is one connector under test.
type Case struct {
	// Start serves m in the source system's own terms (a fake API that
	// reads m on every request, or a folder) and returns the connectors that
	// index it, in the order they run on every sync: an identity source
	// before the content source. Each is applied as its own source.
	Start func(t *testing.T, m *Model) []connector.Connector
	// Publish, when set, writes m into the source before every sync, for
	// sources that cannot read it live. It is called with m locked.
	Publish func(t *testing.T, m *Model)
	// TeamGroup, when set, says the connectors report no team membership of
	// their own: it names the group token a team's documents carry, and the
	// check sets that group's members from the model before every sync, as
	// a directory source or the principals API would.
	TeamGroup func(team string) string
	// Break makes the source refuse, from now on, one part of it: the
	// channel, repository or user that holds d, which it still lists. Leave
	// it nil for a source that is read as one whole.
	Break func(d *Doc)
}

// directory is the pseudo-source that holds memberships set from outside.
const directory = "directory"

type runner struct {
	t       *testing.T
	c       Case
	m       *Model
	conns   []connector.Connector
	sink    *Sink
	cursors []string
}

func sourceName(i int) string { return fmt.Sprintf("source%d", i) }

// sync brings the sink in step with the model. With replay, every batch is
// applied, then asked for and applied again from the cursor before it.
func (r *runner) sync(sink *Sink, cursors []string, replay bool) Stats {
	r.t.Helper()
	r.m.Lock()
	if r.c.Publish != nil {
		r.c.Publish(r.t, r.m)
	}
	if r.c.TeamGroup != nil {
		for team, members := range r.m.Teams {
			sink.SetGroup(directory, r.c.TeamGroup(team), members)
		}
	}
	r.m.Unlock()
	var st Stats
	for i, c := range r.conns {
		if !replay {
			got, cur, _ := sink.Run(r.t, c, sourceName(i), cursors[i])
			st.add(got)
			cursors[i] = cur
			continue
		}
		got, cur := r.replayRun(sink, c, sourceName(i), cursors[i])
		st.add(got)
		cursors[i] = cur
	}
	return st
}

func (r *runner) replayRun(sink *Sink, c connector.Connector, source, cursor string) (Stats, string) {
	r.t.Helper()
	var st Stats
	ctx := context.Background()
	for n := 1; n <= MaxBatches; n++ {
		b, err := c.NextBatch(ctx, cursor)
		if err != nil {
			r.t.Fatalf("%s: batch %d: %v", source, n, err)
		}
		CheckEvents(r.t, source, b.Events)
		got, err := sink.Apply(source, b.Events)
		if err != nil {
			r.t.Fatalf("%s: applying batch %d: %v", source, n, err)
		}
		st.add(got)
		// The cursor was not saved: the batch is asked for again from the
		// last saved cursor and applied a second time.
		again, err := c.NextBatch(ctx, cursor)
		if err != nil {
			r.t.Fatalf("%s: batch %d asked for again from its cursor: %v", source, n, err)
		}
		CheckEvents(r.t, source, again.Events)
		if _, err := sink.Apply(source, again.Events); err != nil {
			r.t.Fatalf("%s: applying batch %d again: %v", source, n, err)
		}
		cursor = again.Cursor
		if !again.More {
			return st, cursor
		}
	}
	r.t.Fatalf("%s: the run did not end after %d batches", source, MaxBatches)
	return st, cursor
}

// whoFinds lists the people who can read a document whose title or text
// holds word.
func (r *runner) whoFinds(word string) []string {
	var out []string
	for _, person := range People {
		p := r.sink.Principal(person)
		found := false
		for _, docs := range r.sink.Docs {
			for _, d := range docs {
				if (strings.Contains(strings.ToLower(d.Text), word) || strings.Contains(strings.ToLower(d.Title), word)) && p.CanSee(d.ACL) {
					found = true
				}
			}
		}
		if found {
			out = append(out, person)
		}
	}
	return out
}

func (r *runner) expect(step, word string, who ...string) {
	r.t.Helper()
	got := r.whoFinds(word)
	if !equal(got, who) {
		r.t.Errorf("after %s: the people who can read %q are %v; the source lets %v open it", step, word, got, who)
	}
}

func (r *runner) count(step string, want int) {
	r.t.Helper()
	if got := r.sink.Count(); got != want {
		r.t.Errorf("after %s: %d documents, want %d", step, got, want)
	}
}

// find returns the source and stored document holding word.
func (r *runner) find(word string) (string, *Stored) {
	for src, docs := range r.sink.Docs {
		for _, d := range docs {
			if strings.Contains(strings.ToLower(d.Text), word) {
				return src, d
			}
		}
	}
	return "", nil
}

// checkFetch compares a live read of every document with what sync stored.
func (r *runner) checkFetch(step string) {
	r.t.Helper()
	for i, c := range r.conns {
		f, ok := c.(connector.Fetcher)
		if !ok {
			continue
		}
		src := sourceName(i)
		ids := make([]string, 0, len(r.sink.Docs[src]))
		for id := range r.sink.Docs[src] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			stored := r.sink.Docs[src][id]
			d, err := f.Fetch(context.Background(), id)
			if err != nil {
				r.t.Errorf("after %s: fetch %s/%s: %v", step, src, id, err)
				continue
			}
			text, _ := Text(d)
			title := strings.TrimSpace(d.Title)
			if title == "" {
				title = d.ExternalID
			}
			if d.ExternalID != id {
				r.t.Errorf("after %s: fetch %s/%s returned external id %q", step, src, id, d.ExternalID)
			}
			if title != stored.Title || text != stored.Text {
				r.t.Errorf("after %s: fetch %s/%s differs from sync:\n  fetch %q / %q\n  sync  %q / %q", step, src, id, title, text, stored.Title, stored.Text)
			}
			if err := CheckACL(d.ACL); err != nil {
				r.t.Errorf("after %s: fetch %s/%s: %v", step, src, id, err)
			}
			if !equal(sortedACL(d.ACL), stored.ACL) {
				r.t.Errorf("after %s: fetch %s/%s ACL %v, sync stored %v", step, src, id, sortedACL(d.ACL), stored.ACL)
			}
		}
	}
}

// Run plays the scenario against one connector.
func Run(t *testing.T, c Case) {
	m := NewModel()
	m.SetTeam("eng", Bob)
	m.Add("roadmap", "Roadmap", "The quarterly roadmap covers the falcon launch.", ToEveryone())
	m.Add("salary", "Salary bands", "Compensation bands for the heron level.", ToPeople(Alice))
	m.Add("incident", "Incident review", "Root cause of the osprey outage.", ToTeam("eng"))
	m.Add("retro", "Retro notes", "What went well in the pelican sprint.", ToPeople(Bob, Carol))

	r := &runner{t: t, c: c, m: m, sink: NewSink()}
	r.conns = c.Start(t, m)
	if len(r.conns) == 0 {
		t.Fatal("Start returned no connectors")
	}
	r.cursors = make([]string, len(r.conns))
	change := func(f func()) { m.Lock(); f(); m.Unlock() }

	// 1. A full sync.
	st := r.sync(r.sink, r.cursors, false)
	if st.Upserted != 4 {
		t.Errorf("the full sync indexed %d documents, want 4: %+v", st.Upserted, st)
	}
	step := "the full sync"
	r.count(step, 4)
	r.expect(step, "falcon", Alice, Bob, Carol, Dave)
	r.expect(step, "heron", Alice)
	r.expect(step, "osprey", Bob)
	r.expect(step, "pelican", Bob, Carol)
	if _, d := r.find("heron"); d == nil || !strings.Contains(d.Text, "Compensation bands for the heron level.") {
		t.Errorf("after %s: the full text of a document is not kept: %+v", step, d)
	}
	r.checkFetch(step)

	// 2. Nothing changed: idempotent.
	before := r.sink.snapshot()
	st = r.sync(r.sink, r.cursors, false)
	if st.Upserted != 0 || st.Deleted != 0 {
		t.Errorf("a sync with nothing changed indexed %d and deleted %d documents", st.Upserted, st.Deleted)
	}
	if d := diff(before, r.sink.snapshot()); d != "" {
		t.Errorf("a sync with nothing changed changed the state:\n%s", d)
	}

	// 3. An edit and a new document, every batch applied twice.
	change(func() {
		m.Edit("roadmap", "The quarterly roadmap now covers the kestrel launch.")
		m.Add("handbook", "Handbook", "How we work, from the egret onboarding guide.", ToEveryone())
	})
	r.sync(r.sink, r.cursors, true)
	step = "an edit and a new document"
	r.count(step, 5)
	r.expect(step, "kestrel", Alice, Bob, Carol, Dave)
	r.expect(step, "falcon")
	r.expect(step, "egret", Alice, Bob, Carol, Dave)
	r.checkFetch(step)

	// 4. A document shared with someone else instead.
	change(func() { m.Share("salary", ToPeople(Carol)) })
	r.sync(r.sink, r.cursors, false)
	r.expect("a permission change", "heron", Carol)

	// 5. The team changes.
	change(func() { m.SetTeam("eng", Dave) })
	r.sync(r.sink, r.cursors, false)
	r.expect("a team change", "osprey", Dave)

	// 6. A deletion.
	retroSource, retro := r.find("pelican")
	change(func() { m.Remove("retro") })
	st = r.sync(r.sink, r.cursors, false)
	if st.Deleted < 1 {
		t.Errorf("the deletion was not reported: %+v", st)
	}
	step = "a deletion"
	r.count(step, 4)
	r.expect(step, "pelican")
	step = "all steps"
	r.expect(step, "kestrel", Alice, Bob, Carol, Dave)
	r.expect(step, "heron", Carol)
	r.expect(step, "osprey", Dave)
	r.checkFetch(step)
	if retro != nil {
		for i, c := range r.conns {
			if f, ok := c.(connector.Fetcher); ok && sourceName(i) == retroSource {
				if _, err := f.Fetch(context.Background(), retro.ExternalID); !errors.Is(err, connector.ErrGone) {
					t.Errorf("fetching the deleted document %q: got %v, want ErrGone", retro.ExternalID, err)
				}
			}
		}
	}

	// 7. A fresh full run ends where the incremental runs did.
	fresh := NewSink()
	r.sync(fresh, make([]string, len(r.conns)), false)
	if d := diff(fresh.snapshot(), r.sink.snapshot()); d != "" {
		t.Errorf("a fresh full run (want) and the incremental runs (got) disagree:\n%s", d)
	}

	// 8. Once more with nothing changed.
	before = r.sink.snapshot()
	st = r.sync(r.sink, r.cursors, false)
	if st.Upserted != 0 || st.Deleted != 0 {
		t.Errorf("a last sync with nothing changed indexed %d and deleted %d documents", st.Upserted, st.Deleted)
	}
	if d := diff(before, r.sink.snapshot()); d != "" {
		t.Errorf("a last sync with nothing changed changed the state:\n%s", d)
	}

	// 9. One part of the source fails for good; the rest goes on.
	if c.Break == nil {
		return
	}
	change(func() { c.Break(m.Docs["salary"]) })
	r.syncDespiteErrors()
	change(func() {
		m.Edit("roadmap", "The quarterly roadmap settles on the merlin launch.")
		m.Add("notes", "Meeting notes", "We agreed on the plover budget.", ToEveryone())
		m.Share("handbook", ToPeople(Bob))
		m.SetTeam("eng", Bob)
	})
	r.syncDespiteErrors()
	step = "one part of the source failing"
	r.expect(step, "merlin", Alice, Bob, Carol, Dave)
	r.expect(step, "plover", Alice, Bob, Carol, Dave)
	r.expect(step, "egret", Bob)
	r.expect(step, "osprey", Bob)
	r.expect(step, "heron", Carol)
}

// syncDespiteErrors runs every connector three times, as a schedule would: a
// run that fails ends there, and the next goes on from its last cursor.
func (r *runner) syncDespiteErrors() {
	r.t.Helper()
	for range 3 {
		for i, c := range r.conns {
			for n := 1; ; n++ {
				if n > MaxBatches {
					r.t.Fatalf("%s: the run did not end after %d batches", sourceName(i), MaxBatches)
				}
				b, err := c.NextBatch(context.Background(), r.cursors[i])
				if err != nil {
					r.t.Logf("%s: a run failed: %v", sourceName(i), err)
					break
				}
				CheckEvents(r.t, sourceName(i), b.Events)
				if _, err := r.sink.Apply(sourceName(i), b.Events); err != nil {
					r.t.Fatalf("%s: applying batch %d: %v", sourceName(i), n, err)
				}
				r.cursors[i] = b.Cursor
				if !b.More {
					break
				}
			}
		}
	}
}
