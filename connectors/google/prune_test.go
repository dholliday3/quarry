package google

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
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
// For a user Drive refuses, trying again so soon would list everything for
// nothing: that prune is next due after prune_hours.
func TestDrivePruneFailingForOneUserRemovesNothing(t *testing.T) {
	for code, retry := range map[int]time.Duration{http.StatusInternalServerError: time.Hour, http.StatusForbidden: 24 * time.Hour} {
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
			if p.Prune.Aborted != (retry == time.Hour) || !strings.Contains(p.Prune.Error, "ben@acme.com") || p.PruneID != "" || p.Prune.Last == d.now().Unix() {
				t.Errorf("prune state %+v", p)
			}
			if status, ok := connector.PruneStatus(cur); !ok || status.Error == "" {
				t.Errorf("status %+v", status)
			}
			// Not again before its time.
			fake.failFiles = nil
			before := fake.count("prune ana@acme.com")
			later(d, 25*time.Hour+retry-time.Minute)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if fake.count("prune ana@acme.com") != before || s.Doc("drive", "f-roadmap") == nil {
				t.Error("a failed prune was tried again too soon")
			}
			later(d, 25*time.Hour+retry+time.Minute)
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
		if p := readCursor(t, cur); len(p.PruneScopes) == 1 {
			break
		}
	}
	if p := readCursor(t, cur); p.PruneID == "" || len(p.PruneScopes) != 1 || s.Doc("drive", "f-roadmap") == nil {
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

// sharedDriveWorld is driveWorld with a shared drive, eng, whose members
// are ana and ben (ben manages it). Its files have no owner: spec only
// inherits the drive's permissions (and, as ana opened it, is among her
// own files too), secret is in a folder limited to ben, and extra is also
// shared with carl, a permission of its own.
func sharedDriveWorld() *gWorld {
	w := driveWorld()
	drivePerms := []map[string]any{perm("user", "ana@acme.com"), perm("user", "ben@acme.com"), perm("group", "eng@acme.com")}
	w.Drives = []*gDrive{{ID: "d-eng", Members: []string{"ana@acme.com", "ben@acme.com"}, Managers: []string{"ben@acme.com"}, Perms: drivePerms}}
	w.Files = append(w.Files,
		&gFile{ID: "f-spec", Name: "Spec", Mime: "text/plain", Drive: "d-eng", Perms: drivePerms, VisibleTo: []string{"ana@acme.com"},
			Content: []byte("the spec of the heron")},
		&gFile{ID: "f-secret", Name: "Secret", Mime: "text/plain", Drive: "d-eng", Perms: drivePerms[1:2], Content: []byte("the secret egret")},
		&gFile{ID: "f-extra", Name: "Extra", Mime: "text/plain", Drive: "d-eng",
			Perms: append(append([]map[string]any{}, drivePerms...), perm("user", "carl@acme.com")), Content: []byte("the extra ibis")},
	)
	return w
}

// A prune lists each user's own files and each shared drive once, never
// with corpora=allDrives, whose answer may be incomplete. Drive reporting
// an incomplete search fails the listing, removing nothing.
func TestDrivePruneNeverTrustsAnIncompleteSearch(t *testing.T) {
	for _, everywhere := range []bool{false, true} {
		t.Run(map[bool]string{false: "allDrives only", true: "every listing"}[everywhere], func(t *testing.T) {
			w := sharedDriveWorld()
			fake := newFakeGoogle(t, func() *gWorld { return w })
			d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, d, "drive", "")
			if s.Count() != 7 {
				t.Fatalf("%d documents", s.Count())
			}
			fake.mu.Lock()
			w.Files = w.Files[1:] // f-roadmap deleted, with no change seen
			fake.mu.Unlock()
			// As Drive does when a user has many shared drives: an allDrives
			// listing leaves their items out and says so.
			fake.incomplete = func(who string, r *http.Request) bool {
				return r.URL.Query().Get("corpora") == "allDrives" || (everywhere && pruneListing(r))
			}
			later(d, 25*time.Hour)
			_, cur, _ = s.Run(t, d, "drive", cur)
			for _, id := range []string{"f-spec", "f-secret", "f-extra"} {
				if s.Doc("drive", id) == nil {
					t.Errorf("shared drive file %s was removed", id)
				}
			}
			p := readCursor(t, cur)
			if everywhere {
				if s.Doc("drive", "f-roadmap") == nil || !strings.Contains(p.Prune.Error, "incomplete") || !p.Prune.Aborted {
					t.Errorf("an incomplete listing was trusted: %+v", p.Prune)
				}
				return
			}
			if s.Doc("drive", "f-roadmap") != nil || p.Prune.Error != "" || s.Count() != 6 {
				t.Errorf("prune: %d left, %+v", s.Count(), p.Prune)
			}
			if n := fake.count("files.list allDrives  ana@acme.com") + fake.count("files.list allDrives  ben@acme.com"); n != 0 {
				t.Errorf("%d listings asked for allDrives", n)
			}
		})
	}
	// A crawl told its search was incomplete fails, rather than miss files.
	w := sharedDriveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	fake.incomplete = func(string, *http.Request) bool { return true }
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com"}})
	if _, err := d.NextBatch(context.Background(), ""); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Errorf("a crawl took an incomplete search: %v", err)
	}
}

// A shared drive is listed once, as a member who manages it, and its files'
// ACLs come from the drive's permissions: only a file with a permission of
// its own costs a permissions call. Crawl and prune agree on every ACL.
func TestDrivePruneListsEachSharedDriveOnce(t *testing.T) {
	w := sharedDriveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")
	want := map[string]string{
		"f-spec":   "group:google:eng@acme.com,user:ana@acme.com,user:ben@acme.com",
		"f-secret": "user:ben@acme.com",
		"f-extra":  "group:google:eng@acme.com,user:ana@acme.com,user:ben@acme.com,user:carl@acme.com",
	}
	check := func(when string) {
		for id, acl := range want {
			if doc := s.Doc("drive", id); doc == nil || joined(doc.ACL) != acl {
				t.Errorf("%s: %s: %+v, want ACL %s", when, id, doc, acl)
			}
		}
	}
	check("after the first run")
	perms := func(id string) int { return fake.count("drive/v3/files/" + id + "/permissions") }
	spec, secret, extra := perms("f-spec"), perms("f-secret"), perms("f-extra")
	listed := func(who string) int { return fake.count("files.list drive d-eng " + who) }
	ana, ben := listed("ana@acme.com"), listed("ben@acme.com")

	fake.mu.Lock()
	w.Drives[0].Perms = w.Drives[0].Perms[:2] // eng loses the drive
	w.file("f-spec").Perms = w.Drives[0].Perms
	w.file("f-extra").Perms = append(append([]map[string]any{}, w.Drives[0].Perms...), perm("user", "carl@acme.com"))
	fake.mu.Unlock()
	want["f-spec"] = "user:ana@acme.com,user:ben@acme.com"
	want["f-extra"] = "user:ana@acme.com,user:ben@acme.com,user:carl@acme.com"
	later(d, 25*time.Hour)
	s.Run(t, d, "drive", cur)
	check("after the prune")
	if perms("f-spec") != spec || perms("f-secret") != secret {
		t.Errorf("the prune read the permissions of files that only inherit the drive's: %d, %d calls",
			perms("f-spec")-spec, perms("f-secret")-secret)
	}
	if perms("f-extra") == extra {
		t.Error("the prune did not read the permissions of a file with one of its own")
	}
	if listed("ana@acme.com") != ana || listed("ben@acme.com") != ben+1 {
		t.Errorf("the shared drive was listed %d times as ana and %d as ben; want once, as ben who manages it",
			listed("ana@acme.com")-ana, listed("ben@acme.com")-ben)
	}
}

// A file whose permissions nobody can read (its owner is outside the
// domain) gets the same ACL however it is read, by whichever user: in the
// crawl, from the Changes feed, and in a prune.
func TestDriveACLWithoutPermissionsIsTheSameEveryWay(t *testing.T) {
	w := &gWorld{Seq: 1, OwnerOnlyPerms: true, Files: []*gFile{
		{ID: "f-ext", Name: "notes.txt", Mime: "text/plain", Owner: "zed@other.com", VisibleTo: []string{"ana@acme.com", "ben@acme.com"},
			Perms: []map[string]any{perm("anyone", "")}, Content: []byte("external notes")},
		{ID: "f-out", Name: "out.txt", Mime: "text/plain", Owner: "zed@other.com", VisibleTo: []string{"ben@acme.com"},
			Perms: []map[string]any{perm("anyone", "")}, Content: []byte("more notes")},
	}}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	want := map[string]string{"f-ext": "user:ana@acme.com,user:ben@acme.com", "f-out": "user:ben@acme.com"}
	s := conformance.NewSink()
	run := func(cur string) string {
		for more := true; more; {
			b, err := d.NextBatch(context.Background(), cur)
			if err != nil {
				t.Fatal(err)
			}
			for _, ev := range b.Events {
				id, tokens := "", []string(nil)
				switch e := ev.(type) {
				case connector.Upsert:
					id, tokens = e.Doc.ExternalID, e.Doc.ACL
				case connector.SetACL:
					id, tokens = e.ExternalID, e.ACL
				}
				if id != "" && joined(sorted(tokens)) != want[id] {
					t.Errorf("%s sent with ACL %v, want %s", id, tokens, want[id])
				}
			}
			if _, err := s.Apply("drive", b.Events); err != nil {
				t.Fatal(err)
			}
			cur, more = b.Cursor, b.More
		}
		return cur
	}
	cur := run("") // both users' crawls, then a prune
	fake.mu.Lock()
	w.Seq++
	w.Changes = append(w.Changes, gChange{Seq: w.Seq, FileID: "f-ext"})
	fake.mu.Unlock()
	later(d, 25*time.Hour)
	run(cur) // both users' changes, then a prune
	if fake.count("prune ana@acme.com") < 2 {
		t.Error("the prune did not run twice")
	}
}

// A prune that cannot list a user's shared drives, or one shared drive,
// removes nothing: a file only that drive holds would look deleted.
func TestDrivePruneFailingOnASharedDriveRemovesNothing(t *testing.T) {
	for name, fail := range map[string]func(f *fakeGoogle){
		"drives.list": func(f *fakeGoogle) {
			f.failDrives = func(who string) int {
				if who == "ben@acme.com" {
					return http.StatusInternalServerError
				}
				return 0
			}
		},
		"the drive's listing": func(f *fakeGoogle) {
			f.failFiles = func(_ string, r *http.Request) int {
				if pruneListing(r) && r.URL.Query().Get("driveId") == "d-eng" {
					return http.StatusNotFound
				}
				return 0
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := sharedDriveWorld()
			fake := newFakeGoogle(t, func() *gWorld { return w })
			d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, d, "drive", "")
			fake.mu.Lock()
			w.Files = w.Files[1:] // f-roadmap deleted, with no change seen
			fake.mu.Unlock()
			fail(fake)
			later(d, 25*time.Hour)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if s.Doc("drive", "f-roadmap") == nil || s.Count() != 7 {
				t.Errorf("a prune that failed removed files: %d left", s.Count())
			}
			if p := readCursor(t, cur); !p.Prune.Aborted || p.Prune.Error == "" {
				t.Errorf("prune state %+v", p.Prune)
			}
		})
	}
}

// Someone Drive can't be read as any more, suspended or refused the API,
// holds up nobody else: the others' changes are read, and a prune refreshes
// their files' permissions but removes nothing. A file someone else lost is
// never opened to that person on the chance that they have it: it goes, and
// comes back if they do, once they can be read.
func TestDriveGoesOnWithoutABlockedUser(t *testing.T) {
	for _, how := range []string{"suspended", "domainPolicy"} {
		t.Run(how, func(t *testing.T) {
			w := driveWorld()
			fake := newFakeGoogle(t, func() *gWorld { return w })
			users := map[string]any{"users": []string{"ana@acme.com", "ben@acme.com", "eve@acme.com"}}
			d := fake.drive(t, users)
			s := conformance.NewSink()
			_, cur, _ := s.Run(t, d, "drive", "")
			if how == "suspended" {
				fake.suspended = func(who string) bool { return who == "ana@acme.com" }
			} else {
				fake.refuse = func(who string, _ *http.Request) string {
					if who == "ana@acme.com" {
						return "domainPolicy"
					}
					return ""
				}
			}
			fake.mu.Lock()
			// ben deletes a file of his for good, and loses another ana has.
			w.Files = slices.DeleteFunc(w.Files, func(f *gFile) bool { return f.ID == "f-budget" })
			w.file("f-pricing").VisibleTo = []string{"ana@acme.com"}
			w.file("f-board").Perms = []map[string]any{perm("user", "carl@acme.com")}
			w.Files = append(w.Files, &gFile{ID: "f-plan", Name: "Plan", Mime: "application/vnd.google-apps.document",
				Owner: "eve@acme.com", Perms: []map[string]any{perm("user", "eve@acme.com")}, Content: []byte("Hire two people")})
			w.Changes = append(w.Changes, gChange{Seq: 1, FileID: "f-budget"}, gChange{Seq: 1, FileID: "f-pricing"}, gChange{Seq: 1, FileID: "f-plan"})
			w.Seq = 2
			fake.mu.Unlock()
			d = fake.drive(t, users)
			later(d, 25*time.Hour)
			_, cur, _ = s.Run(t, d, "drive", cur)
			if s.Doc("drive", "f-budget") != nil {
				t.Errorf("ben's deleted file is still indexed: %+v", s.Doc("drive", "f-budget"))
			}
			if !canRead(s, "eve@acme.com", "hire two") {
				t.Error("eve's new file was not indexed")
			}
			if got := joined(s.Doc("drive", "f-board").ACL); got != "user:carl@acme.com" {
				t.Errorf("a permission changed with no change listed: %s", got)
			}
			if doc := s.Doc("drive", "f-pricing"); doc != nil {
				t.Errorf("a file nobody asked can open: %+v", doc)
			}
			if s.Doc("drive", "f-roadmap") == nil {
				t.Error("a prune without ana's listing removed her file")
			}
			if p := readCursor(t, cur); !strings.Contains(p.Prune.Error, "ana@acme.com") {
				t.Errorf("prune error %q does not name her", p.Prune.Error)
			}
			if _, err := d.Fetch(context.Background(), "f-pricing"); err == nil || errors.Is(err, connector.ErrGone) {
				t.Errorf("fetching a file only she may have: %v", err)
			}
			fake.suspended, fake.refuse = nil, nil
			s.Run(t, d, "drive", cur)
			if s.Doc("drive", "f-pricing") == nil || s.Doc("drive", "f-budget") != nil {
				t.Error("once ana could be read again, her file did not come back")
			}
		})
	}
}

// With nobody left to read as, a run fails rather than look healthy, and the
// next one reads the user list again.
func TestDriveRunFailsWhenEveryUserIsBlocked(t *testing.T) {
	w := driveWorld()
	w.Users = []map[string]any{{"primaryEmail": "ana@acme.com"}, {"primaryEmail": "ben@acme.com"}}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	fake.suspended = func(who string) bool { return who != "admin@acme.com" && who != "eve@acme.com" }
	d := fake.drive(t, map[string]any{"all_users": true, "admin": "admin@acme.com"})
	s := conformance.NewSink()
	cur, err := "", error(nil)
	for range 10 {
		var b connector.Batch
		if b, err = d.NextBatch(context.Background(), cur); err != nil || !b.More {
			break
		}
		cur = b.Cursor
	}
	if err == nil || !strings.Contains(err.Error(), "ben@acme.com") {
		t.Fatalf("the run ended with %v", err)
	}
	fake.mu.Lock()
	w.Users = []map[string]any{{"primaryEmail": "eve@acme.com"}}
	w.file("f-roadmap").Owner = "eve@acme.com"
	fake.mu.Unlock()
	s.Run(t, d, "drive", cur)
	if s.Doc("drive", "f-roadmap") == nil {
		t.Error("the next run did not read the new user list")
	}
}

// A user refused Drive's API midway, in a shared drive's listing, is not
// taken for crawled: the drive's files are read once they can be again.
func TestDriveUserBlockedMidCrawlIsCrawledAgain(t *testing.T) {
	w := sharedDriveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	fake.refuse = func(who string, r *http.Request) string {
		if who == "ben@acme.com" && r.URL.Query().Get("corpora") == "drive" {
			return "domainPolicy"
		}
		return ""
	}
	d := fake.drive(t, map[string]any{"users": []string{"ben@acme.com", "eve@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")
	if _, ok := readCursor(t, cur).Tokens["ben@acme.com"]; ok || s.Doc("drive", "f-budget") == nil {
		t.Error("ben counts as crawled, or his own files were not kept")
	}
	fake.refuse = nil
	s.Run(t, d, "drive", cur)
	if s.Doc("drive", "f-secret") == nil {
		t.Error("the shared drive's files were never read")
	}
}
