package google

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

func readCursor(t *testing.T, cur string) driveCursor {
	t.Helper()
	var st driveCursor
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	return st
}

func later(d *Drive, by time.Duration) {
	at := time.Now().Add(by)
	d.now = func() time.Time { return at }
}

// A permission narrowed at Drive with no Changes entry (as for a shared
// drive's members) reaches the index at the next prune, not before, and
// no file's content is read again for it.
func TestDrivePruneRefreshesPermissions(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")
	exports, downloads := fake.count("drive/v3/files/f-roadmap/export"), fake.count("drive/v3/files/f-board")

	fake.mu.Lock()
	w.file("f-roadmap").Perms = []map[string]any{perm("user", "ana@acme.com")}
	w.file("f-board").Perms = []map[string]any{perm("user", "carl@acme.com")} // read from the permissions endpoint
	fake.mu.Unlock()
	st, cur, _ := s.Run(t, d, "drive", cur)
	if st.Upserted != 0 || joined(s.Doc("drive", "f-roadmap").ACL) != "group:google:eng@acme.com,user:ana@acme.com" {
		t.Errorf("the ACL changed before the prune was due: %+v", st)
	}

	later(d, 25*time.Hour)
	st, cur, _ = s.Run(t, d, "drive", cur)
	if got := joined(s.Doc("drive", "f-roadmap").ACL); got != "user:ana@acme.com" {
		t.Errorf("after the prune the roadmap's ACL is %s", got)
	}
	if got := joined(s.Doc("drive", "f-board").ACL); got != "user:carl@acme.com" {
		t.Errorf("after the prune the board minutes' ACL is %s", got)
	}
	if st.Upserted != 2 || st.Deleted != 0 || s.Count() != 4 {
		t.Errorf("prune: %+v, %d documents", st, s.Count())
	}
	if fake.count("drive/v3/files/f-roadmap/export") != exports || fake.count("drive/v3/files/f-board") != downloads {
		t.Error("the prune read a file's content again")
	}
	p := readCursor(t, cur)
	if p.Prune.Last != d.now().Unix() || p.Prune.Error != "" || p.PruneID != "" || p.PruneKept != 4 {
		t.Errorf("prune state %+v", p)
	}
	if status, ok := connector.PruneStatus(cur); !ok || status.Last != p.Prune.Last {
		t.Errorf("status %+v", status)
	}
}

// Files only a user no longer crawled could open are removed by the next
// prune; a file someone else crawled can open stays, with the ACL read as
// them.
func TestDrivePruneRemovesFilesOnlyADroppedUserSaw(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	both := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, both, "drive", "")
	if s.Count() != 4 {
		t.Fatalf("%d documents", s.Count())
	}
	fake.mu.Lock()
	w.file("f-pricing").Perms = []map[string]any{perm("user", "ana@acme.com")}
	fake.mu.Unlock()

	// ben is no longer crawled (dropped from users, or suspended with
	// all_users): his Changes feed is no longer read, so only a prune sees.
	ana := fake.drive(t, map[string]any{"users": []string{"ana@acme.com"}})
	st, cur, _ := s.Run(t, ana, "drive", cur)
	if st.Deleted != 0 || s.Doc("drive", "f-budget") == nil {
		t.Errorf("removed before the prune: %+v", st)
	}
	later(ana, 25*time.Hour)
	st, _, _ = s.Run(t, ana, "drive", cur)
	if s.Doc("drive", "f-budget") != nil || s.Doc("drive", "f-board") != nil {
		t.Errorf("files only ben could open stay: %v", s.Docs["drive"])
	}
	if d := s.Doc("drive", "f-pricing"); d == nil || joined(d.ACL) != "user:ana@acme.com" {
		t.Errorf("a file ana can open, read as her: %+v", d)
	}
	if st.Deleted != 2 || s.Count() != 2 {
		t.Errorf("prune: %+v", st)
	}
}

// A prune whose listing fails for one user, on a later page or with a 403,
// removes nothing, not even what the other users' listings show is gone;
// it is tried again within the hour, not on every run, and then removes it.
func TestDrivePruneFailingForOneUserRemovesNothing(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusForbidden} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			w := driveWorld()
			fake := newFakeGoogle(t, func() *gWorld { return w })
			d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, d, "drive", "")
			fake.mu.Lock()
			w.Files = w.Files[1:] // f-roadmap deleted, with no change seen
			fake.mu.Unlock()
			fake.failFiles = func(who string, r *http.Request) int {
				if who == "ben@acme.com" && pruneListing(r) && r.URL.Query().Get("pageToken") != "" {
					return code
				}
				return 0
			}
			later(d, 25*time.Hour)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if s.Doc("drive", "f-roadmap") == nil {
				t.Fatal("a prune that failed for one user removed a file")
			}
			p := readCursor(t, cur)
			if !p.Prune.Aborted || !strings.Contains(p.Prune.Error, "ben@acme.com") || p.PruneID != "" || p.Prune.Last == d.now().Unix() {
				t.Errorf("prune state %+v", p)
			}
			if status, ok := connector.PruneStatus(cur); !ok || status.Error == "" {
				t.Errorf("status %+v", status)
			}
			// Not again on the next run, half an hour on.
			fake.failFiles = nil
			before := fake.count("prune ana@acme.com")
			later(d, 25*time.Hour+30*time.Minute)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if fake.count("prune ana@acme.com") != before || s.Doc("drive", "f-roadmap") == nil {
				t.Error("a failed prune was tried again before PruneRetry")
			}
			later(d, 26*time.Hour+time.Minute)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if s.Doc("drive", "f-roadmap") != nil {
				t.Error("the prune tried again did not remove the deleted file")
			}
			if p := readCursor(t, cur); p.Prune.Error != "" || p.Prune.Aborted || p.Prune.Last != d.now().Unix() {
				t.Errorf("prune state after the retry %+v", p)
			}
		})
	}
}

// What a prune lists is kept in memory: a prune taken up by another
// process (a restart) starts over rather than remove from half a listing.
func TestDrivePruneStartsOverAfterARestart(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")
	fake.mu.Lock()
	w.Files = w.Files[1:] // f-roadmap deleted, with no change seen
	fake.mu.Unlock()
	later(d, 25*time.Hour)
	// Batches until the prune is part way through ben's listing.
	for range 20 {
		b, err := d.NextBatch(context.Background(), cur)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply("drive", b.Events); err != nil {
			t.Fatal(err)
		}
		cur = b.Cursor
		if p := readCursor(t, cur); len(p.PrunePending) == 1 {
			break
		}
	}
	if p := readCursor(t, cur); p.PruneID == "" || len(p.PrunePending) != 1 || s.Doc("drive", "f-roadmap") == nil {
		t.Fatalf("not part way: %+v", p)
	}
	before := fake.count("prune ana@acme.com")
	again := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	later(again, 25*time.Hour)
	s.Run(t, again, "drive", cur)
	if fake.count("prune ana@acme.com") == before {
		t.Error("the prune did not list ana's files again")
	}
	if s.Doc("drive", "f-roadmap") != nil || s.Count() != 3 {
		t.Errorf("after the prune started over: %v", s.Docs["drive"])
	}
}

// A prune in which no user lists any file, after one that kept some, is
// not taken at its word.
func TestDrivePruneEmptyListingRemovesNothing(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")
	fake.mu.Lock()
	for _, f := range w.Files {
		f.Owner, f.VisibleTo = "carl@acme.com", nil
	}
	fake.mu.Unlock()
	later(d, 25*time.Hour)
	_, cur, _ = s.Run(t, d, "drive", cur)
	if s.Count() != 4 {
		t.Errorf("an empty listing removed files: %d left", s.Count())
	}
	if p := readCursor(t, cur); !strings.Contains(p.Prune.Error, "no user listed any file") {
		t.Errorf("prune state %+v", p.Prune)
	}
}

// prune_hours 0 prunes every run; the server's default applies to a
// source that sets none.
func TestDrivePruneSchedule(t *testing.T) {
	for _, c := range []struct {
		name  string
		cfg   map[string]any
		env   map[string]int
		every bool
	}{
		{"default", nil, nil, false},
		{"prune_hours 0", map[string]any{"prune_hours": 0}, nil, true},
		{"server default 0", nil, map[string]int{"google_drive": 0}, true},
		{"own value wins", map[string]any{"prune_hours": 3}, map[string]int{"google_drive": 0}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := driveWorld()
			fake := newFakeGoogle(t, func() *gWorld { return w })
			cfg := map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}}
			for k, v := range c.cfg {
				cfg[k] = v
			}
			env := fake.env()
			env.PruneHours = c.env
			built, err := NewDrive(fake.config(t, cfg), env)
			if err != nil {
				t.Fatal(err)
			}
			d := built.(*Drive)
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, d, "drive", "")
			fake.mu.Lock()
			w.Files = w.Files[1:]
			fake.mu.Unlock()
			s.Run(t, d, "drive", cur)
			if gone := s.Doc("drive", "f-roadmap") == nil; gone != c.every {
				t.Errorf("pruned on the next run: %v, want %v", gone, c.every)
			}
		})
	}
	fake := newFakeGoogle(t, driveWorld)
	if _, err := NewDrive(fake.config(t, map[string]any{"users": []string{"a@acme.com"}, "prune_hours": -1}), fake.env()); err == nil {
		t.Error("a negative prune_hours is refused")
	}
}

// Groups are read in full every run; a listing that fails on any page,
// of the groups or of one group's members, changes no membership.
func TestGroupsListingErrorChangesNothing(t *testing.T) {
	w := driveWorld()
	w.Groups = append(w.Groups, "sales@acme.com", "ops@acme.com")
	w.Members["sales@acme.com"] = []gMember{{Email: "sam@acme.com", Type: "USER"}}
	w.Members["ops@acme.com"] = []gMember{{Email: "olu@acme.com", Type: "USER"}}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	g := fake.groups(t, map[string]any{"admin": "admin@acme.com"})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, g, "groups", "")
	if len(s.Groups["groups"]) != 4 {
		t.Fatalf("groups: %v", s.Groups["groups"])
	}
	if p, ok := connector.PruneStatus(cur); !ok || p.Last == 0 {
		t.Errorf("prune state %+v", p)
	}
	fake.mu.Lock()
	w.Groups = w.Groups[:3]         // ops@acme.com deleted
	w.Members["eng@acme.com"] = nil // eng emptied
	fake.mu.Unlock()
	for name, fail := range map[string]func(r *http.Request) int{
		"groups page 2": func(r *http.Request) int {
			if r.URL.Path == "/admin/directory/v1/groups" && r.URL.Query().Get("pageToken") != "" {
				return http.StatusInternalServerError
			}
			return 0
		},
		"one group's members": func(r *http.Request) int {
			if strings.Contains(r.URL.Path, "sales@acme.com") {
				return http.StatusForbidden
			}
			return 0
		},
	} {
		fake.failDirectory = fail
		if _, err := g.NextBatch(context.Background(), cur); err == nil {
			t.Errorf("%s: a failed listing must fail the run", name)
		}
	}
	fake.failDirectory = nil
	if len(s.Groups["groups"]) != 4 {
		t.Errorf("a failed listing changed memberships: %v", s.Groups["groups"])
	}
	s.Run(t, g, "groups", cur)
	if _, ok := s.Groups["groups"]["group:google:ops@acme.com"]; ok {
		t.Error("a deleted group keeps its members after a whole listing")
	}
	if _, ok := s.Groups["groups"]["group:google:eng@acme.com"]; ok {
		t.Error("an emptied group keeps its members after a whole listing")
	}
}
