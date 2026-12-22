package google

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/drive/v3"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

// perm is a Drive permission; domain and anyone shares are discoverable.
func perm(kind, value string) map[string]any {
	if kind == "domain" {
		return map[string]any{"type": kind, "domain": value, "allowFileDiscovery": true}
	}
	if kind == "anyone" {
		return map[string]any{"type": kind, "allowFileDiscovery": true}
	}
	return map[string]any{"type": kind, "emailAddress": value}
}

func driveWorld() *gWorld {
	return &gWorld{
		Admin: "admin@acme.com",
		Seq:   1,
		Files: []*gFile{
			{ID: "f-roadmap", Name: "Roadmap", Mime: "application/vnd.google-apps.document", Owner: "ana@acme.com",
				Perms: []map[string]any{perm("user", "Ana@acme.com"), perm("group", "Eng@acme.com")}, Content: []byte("Roadmap: ship hybrid search in Q1")},
			{ID: "f-pricing", Name: "Pricing.pdf", Mime: "application/pdf", Owner: "carl@acme.com", VisibleTo: []string{"ana@acme.com", "ben@acme.com"},
				Perms: []map[string]any{perm("domain", "ACME.com")}, Content: pdf("Enterprise plan costs forty dollars per seat")},
			{ID: "f-budget", Name: "Budget", Mime: "application/vnd.google-apps.spreadsheet", Owner: "ben@acme.com",
				Perms: []map[string]any{perm("user", "ben@acme.com")}, Content: xlsx("Laptops 12000", "Offsite in Lisbon")},
			{ID: "f-board", Name: "Board minutes.docx", Mime: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
				Owner: "carl@acme.com", VisibleTo: []string{"ben@acme.com"}, Unlisted: true,
				Perms:   []map[string]any{perm("group", "finance@acme.com"), perm("user", "carl@acme.com")},
				Content: docx("Board approved the acquisition budget")},
			{ID: "f-folder", Name: "Team folder", Mime: "application/vnd.google-apps.folder", Owner: "ana@acme.com"},
		},
		Groups: []string{"eng@acme.com", "Finance@acme.com"},
		Members: map[string][]gMember{
			"eng@acme.com": {
				{Email: "carol@acme.com", Type: "USER", Status: "ACTIVE"},
				{Email: "platform@acme.com", Type: "GROUP"},
				{Email: "gone@acme.com", Type: "USER", Status: "SUSPENDED"},
			},
			"Finance@acme.com": {{Email: "Dan@acme.com", Type: "USER", Status: "ACTIVE"}},
		},
	}
}

func find(s *conformance.Sink, word string) *conformance.Stored {
	for _, docs := range s.Docs {
		for _, d := range docs {
			if strings.Contains(strings.ToLower(d.Text), word) {
				return d
			}
		}
	}
	return nil
}

func canRead(s *conformance.Sink, email, word string) bool {
	d := find(s, word)
	return d != nil && s.Principal(email).CanSee(d.ACL)
}

func joined(tokens []string) string { return strings.Join(tokens, ",") }

func sorted(tokens []string) []string {
	out := acl.Normalize(tokens)
	sort.Strings(out)
	return out
}

func TestDriveAndGroupsWithPermissionsAndChanges(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	drive := fake.drive(t, map[string]any{"users": []string{"Ana@acme.com", "ben@acme.com"}})
	groups := fake.groups(t, map[string]any{"admin": "admin@acme.com"})
	s := conformance.NewSink()

	st, dcur, batches := s.Run(t, drive, "drive", "")
	// Two pages for each user, then a first prune listing them again (ids
	// and permissions only) over as many batches.
	if batches != 8 || s.Count() != 4 {
		t.Fatalf("%d batches, %d documents (the folder is skipped): %+v", batches, s.Count(), st)
	}
	for word, want := range map[string]string{
		"hybrid search":   "group:google:eng@acme.com,user:ana@acme.com",
		"enterprise plan": "domain:acme.com",
		"laptops":         "user:ben@acme.com",
		// The same spreadsheet's second tab.
		"lisbon": "user:ben@acme.com",
		// Shared drive items list no permissions: read from the endpoint, page by page.
		"acquisition budget": "group:google:finance@acme.com,user:carl@acme.com",
	} {
		d := find(s, word)
		if d == nil {
			t.Errorf("no document holds %q", word)
			continue
		}
		if joined(d.ACL) != want {
			t.Errorf("%s ACL %s, want %s", d.Title, joined(d.ACL), want)
		}
	}
	if d := s.Doc("drive", "f-roadmap"); d.Author != "Ana" || d.URL != "https://drive.example/f-roadmap" || d.UpdatedAt != 1796119200 {
		t.Errorf("roadmap: %+v", d)
	}
	if !canRead(s, "erin@acme.com", "enterprise plan") || canRead(s, "erin@other.com", "enterprise plan") {
		t.Error("a domain share is open to the domain alone")
	}
	if canRead(s, "ana@acme.com", "laptops") || !canRead(s, "ben@acme.com", "laptops") {
		t.Error("only ben reads his budget")
	}
	// Group grants resolve once the groups source has synced.
	if canRead(s, "carol@acme.com", "roadmap") || canRead(s, "dan@acme.com", "acquisition") {
		t.Error("group members read before the groups source synced")
	}
	gst, gcur, _ := s.Run(t, groups, "groups", "")
	if gst.Groups != 2 {
		t.Errorf("groups: %+v", gst)
	}
	if !canRead(s, "carol@acme.com", "roadmap") || !canRead(s, "dan@acme.com", "acquisition") {
		t.Errorf("group members cannot read: %v", s.Groups)
	}
	if canRead(s, "gone@acme.com", "roadmap") || canRead(s, "platform@acme.com", "roadmap") {
		t.Error("suspended members and nested group entries are not people")
	}

	// Changes: an edit, a trash, a lost share someone else still has, and a
	// lost share nobody else has.
	fake.mu.Lock()
	w.file("f-roadmap").Content = []byte("Roadmap: ship hybrid search in Q2")
	w.file("f-budget").Trashed = true
	w.file("f-pricing").VisibleTo = []string{"ben@acme.com"}
	w.file("f-board").VisibleTo = nil
	w.Changes = append(w.Changes,
		gChange{w.Seq, "f-roadmap", "ana@acme.com"}, gChange{w.Seq, "f-budget", "ben@acme.com"},
		gChange{w.Seq, "f-pricing", "ana@acme.com"}, gChange{w.Seq, "f-board", "ben@acme.com"})
	w.Seq++
	fake.mu.Unlock()
	st, dcur, _ = s.Run(t, drive, "drive", dcur)
	if st.Upserted != 1 || st.Deleted != 2 {
		t.Errorf("changes: %+v", st)
	}
	if d := s.Doc("drive", "f-roadmap"); !strings.Contains(d.Text, "Q2") {
		t.Errorf("roadmap text %q", d.Text)
	}
	if s.Doc("drive", "f-budget") != nil || s.Doc("drive", "f-board") != nil || s.Doc("drive", "f-pricing") == nil {
		t.Errorf("after changes: %v", s.Docs["drive"])
	}
	// Nothing new: nothing changes.
	st, _, _ = s.Run(t, drive, "drive", dcur)
	if st.Upserted != 0 || st.Deleted != 0 || st.Unchanged != 0 {
		t.Errorf("no changes: %+v", st)
	}

	// A group deleted from the directory loses its members.
	fake.mu.Lock()
	w.Groups = w.Groups[:1]
	fake.mu.Unlock()
	s.Run(t, groups, "groups", gcur)
	if _, ok := s.Groups["groups"]["group:google:finance@acme.com"]; ok {
		t.Error("a deleted group keeps its members")
	}
	if s.Principal("carol@acme.com").CanSee([]string{"group:google:eng@acme.com"}) == false {
		t.Error("other groups stay")
	}
}

// Only a file's owner may read its permissions: they are read as the owner.
// When the owner is outside the domain, the crawling user alone may read it.
func TestPermissionsReadAsTheOwner(t *testing.T) {
	w := &gWorld{Seq: 1, OwnerOnlyPerms: true, Files: []*gFile{
		{ID: "f-plan", Name: "Plan", Mime: "text/plain", Owner: "admin@acme.com", VisibleTo: []string{"ana@acme.com"},
			Perms: []map[string]any{perm("user", "admin@acme.com"), perm("anyone", "")}, Content: []byte("the plan.txt")},
		{ID: "f-ext", Name: "notes.txt", Mime: "text/plain", Owner: "zed@other.com", VisibleTo: []string{"ana@acme.com"},
			Perms: []map[string]any{perm("anyone", "")}, Content: []byte("external notes")},
		{ID: "f-img", Name: "photo.png", Mime: "image/png", Owner: "ana@acme.com", Perms: []map[string]any{perm("user", "ana@acme.com")}, Content: []byte{0x89, 'P'}},
	}}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	s := conformance.NewSink()
	s.Run(t, fake.drive(t, map[string]any{"users": []string{"ana@acme.com"}}), "drive", "")
	if got := joined(s.Doc("drive", "f-plan").ACL); got != "public,user:admin@acme.com" {
		t.Errorf("plan ACL %s", got)
	}
	if got := joined(s.Doc("drive", "f-ext").ACL); got != "user:ana@acme.com" {
		t.Errorf("a file whose permissions cannot be read is open to the crawling user alone: %s", got)
	}
	if d := s.Doc("drive", "f-img"); d == nil || d.Text != "" || d.Title != "photo.png" {
		t.Errorf("a file Quarry cannot read is indexed by title: %+v", d)
	}
}

func TestFetch(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	drive := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	s.Run(t, drive, "drive", "")
	for id, stored := range s.Docs["drive"] {
		d, err := drive.Fetch(context.Background(), id)
		if err != nil {
			t.Fatalf("fetch %s: %v", id, err)
		}
		text, _ := conformance.Text(d)
		if text != stored.Text || d.Title != stored.Title || joined(sorted(d.ACL)) != joined(stored.ACL) {
			t.Errorf("fetch %s differs:\n%+v\n%+v", id, d, stored)
		}
	}
	fake.mu.Lock()
	w.file("f-budget").Trashed = true
	fake.mu.Unlock()
	for _, id := range []string{"f-budget", "f-folder", "f-missing", "", "../x"} {
		if _, err := drive.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %q: %v, want ErrGone", id, err)
		}
	}
}

func TestAllUsersAndTokenCache(t *testing.T) {
	w := driveWorld()
	w.Users = []map[string]any{
		{"primaryEmail": "Ana@acme.com"}, {"primaryEmail": "ben@acme.com"}, {"primaryEmail": "old@acme.com", "suspended": true},
	}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	drive := fake.drive(t, map[string]any{"all_users": true, "admin": "admin@acme.com"})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, drive, "drive", "")
	if s.Count() != 4 {
		t.Errorf("all users: %d documents", s.Count())
	}
	if !strings.Contains(cur, `"ana@acme.com"`) || strings.Contains(cur, "old@acme.com") {
		t.Errorf("cursor %s", cur)
	}
	first := fake.tokens.Load()
	s.Run(t, drive, "drive", cur)
	// admin for the user list, ana and ben for Drive, carl (owner) for
	// nothing: tokens are minted once each and reused.
	if first > 4 || fake.tokens.Load() != first {
		t.Errorf("token requests: %d, then %d", first, fake.tokens.Load())
	}
}

func TestAccessToken(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	fake.staticToken, fake.staticUser = "ya29.test-token", "ana@acme.com"
	raw, _ := json.Marshal(map[string]any{"access_token": fake.staticToken, "api_base": fake.srv.URL})
	c, err := NewDrive(raw, fake.env())
	if err != nil {
		t.Fatal(err)
	}
	s := conformance.NewSink()
	s.Run(t, c, "drive", "")
	if s.Count() != 2 || s.Doc("drive", "f-roadmap") == nil || s.Doc("drive", "f-pricing") == nil {
		t.Errorf("ana's files: %v", s.Docs["drive"])
	}
}

func TestConfig(t *testing.T) {
	fake := newFakeGoogle(t, driveWorld)
	sa := serviceAccount(t, "https://oauth2.googleapis.com/token")
	saString, _ := json.Marshal(sa)
	ok := func(kind string, cfg map[string]any, env connector.Env) error {
		raw, _ := json.Marshal(cfg)
		var err error
		if kind == "drive" {
			_, err = NewDrive(raw, env)
		} else {
			_, err = NewGroups(raw, env)
		}
		return err
	}
	strict := connector.Env{}
	if err := ok("drive", map[string]any{"service_account": sa, "users": []string{"a@acme.com"}}, strict); err != nil {
		t.Errorf("a plain config: %v", err)
	}
	if err := ok("drive", map[string]any{"service_account": string(saString), "users": []string{"a@acme.com"}}, strict); err != nil {
		t.Errorf("a service account as a JSON string: %v", err)
	}
	if err := ok("groups", map[string]any{"service_account": sa, "admin": "admin@acme.com", "api_base": "https://www.googleapis.com/"}, strict); err != nil {
		t.Errorf("the default api base spelled out: %v", err)
	}
	for name, cfg := range map[string]map[string]any{
		"custom api_base":     {"service_account": sa, "users": []string{"a@acme.com"}, "api_base": fake.srv.URL},
		"custom token_uri":    {"service_account": sa, "users": []string{"a@acme.com"}, "token_uri": fake.srv.URL + "/token"},
		"key's own token_uri": {"service_account": serviceAccount(t, fake.srv.URL+"/token"), "users": []string{"a@acme.com"}},
		"no users":            {"service_account": sa},
		"all_users, no admin": {"service_account": sa, "all_users": true},
		"no credentials":      {"users": []string{"a@acme.com"}},
		"not a key":           {"service_account": map[string]any{"type": "authorized_user"}, "users": []string{"a@acme.com"}},
		"misspelt key":        {"service_account": sa, "user": []string{"a@acme.com"}, "all_users": true, "admin": "admin@acme.com"},
	} {
		if err := ok("drive", cfg, strict); err == nil {
			t.Errorf("%s should be refused", name)
		}
	}
	if err := ok("groups", map[string]any{"service_account": sa}, strict); err == nil {
		t.Error("groups without admin should be refused")
	}
	if err := ok("groups", map[string]any{"access_token": "x", "admin": "a@acme.com"}, strict); err == nil {
		t.Error("groups with an access token should be refused")
	}
	if err := ok("groups", map[string]any{"service_account": sa, "admin": "admin@acme.com", "costumer": "C123"}, strict); err == nil {
		t.Error("groups with a misspelt key should be refused")
	}
}

func TestLinkOnlySharesDoNotWidenSearch(t *testing.T) {
	got := aclFor("me@acme.com", []*drive.Permission{
		{Type: "user", EmailAddress: "ana@acme.com"},
		{Type: "anyone"},
		{Type: "domain", Domain: "acme.com"},
	})
	if strings.Join(got, ",") != "user:ana@acme.com" {
		t.Fatalf("link-only shares widened the ACL: %v", got)
	}
}

// A change about a shared drive itself has no file id: it is passed over,
// not read as a file nobody can open any more.
func TestSharedDriveChangesAreSkipped(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	drive := fake.drive(t, map[string]any{"users": []string{"ana@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, drive, "drive", "")
	before := s.Count()
	fake.mu.Lock()
	w.Changes = append(w.Changes, gChange{w.Seq, "drive:0AsharedDrive", "ana@acme.com"})
	w.Seq++
	fake.mu.Unlock()
	gets := fake.count("drive/v3/files/")
	st, _, _ := s.Run(t, drive, "drive", cur)
	if st.Deleted != 0 || st.Upserted != 0 || s.Count() != before {
		t.Errorf("a shared drive change touched documents: %+v", st)
	}
	if got := fake.count("drive/v3/files/"); got != gets {
		t.Errorf("a shared drive change was read as a file with no id: %d requests", got-gets)
	}
}

// Fetch lists the domain's users once, not on every call.
func TestFetchKeepsTheUserList(t *testing.T) {
	w := driveWorld()
	w.Users = []map[string]any{{"primaryEmail": "ana@acme.com"}, {"primaryEmail": "ben@acme.com"}}
	fake := newFakeGoogle(t, func() *gWorld { return w })
	drive := fake.drive(t, map[string]any{"all_users": true, "admin": "admin@acme.com"})
	for range 3 {
		if _, err := drive.Fetch(context.Background(), "f-roadmap"); err != nil {
			t.Fatal(err)
		}
	}
	if got := fake.count("admin/directory/v1/users"); got != 1 {
		t.Errorf("three fetches listed users %d times", got)
	}
	drive.now = func() time.Time { return time.Now().Add(subjectsTTL + time.Minute) }
	if _, err := drive.Fetch(context.Background(), "f-roadmap"); err != nil {
		t.Fatal(err)
	}
	if got := fake.count("admin/directory/v1/users"); got != 2 {
		t.Errorf("an old user list is read again: %d lists", got)
	}
}

// Drive answers rate limits with 403. One that passes is waited out; one
// that does not fails the run, and a run after it goes on: no file is taken
// for deleted, or loses its text, because Drive was busy.
func TestRateLimitIsNotLostAccess(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	d := fake.drive(t, map[string]any{"users": []string{"ana@acme.com", "ben@acme.com"}})
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, d, "drive", "")

	// ana loses the pricing sheet, which ben still has; the roadmap changed.
	fake.mu.Lock()
	w.file("f-pricing").VisibleTo = []string{"ben@acme.com"}
	w.file("f-roadmap").Content = []byte("Roadmap: ship hybrid search in Q2")
	w.Changes = append(w.Changes, gChange{Seq: 1, FileID: "f-roadmap"}, gChange{Seq: 1, FileID: "f-pricing"})
	w.Seq = 2
	fake.mu.Unlock()
	for _, busy := range []string{"/drive/v3/files/f-pricing", "/drive/v3/files/f-roadmap/export"} {
		fake.refuse = func(_ string, r *http.Request) string {
			if r.URL.Path == busy {
				return "userRateLimitExceeded"
			}
			return ""
		}
		if _, err := d.NextBatch(context.Background(), cur); err == nil {
			t.Errorf("%s: a rate limit that never passed was taken for an answer", busy)
		}
		if _, err := d.Fetch(context.Background(), strings.Split(busy, "/")[4]); err == nil || errors.Is(err, connector.ErrGone) {
			t.Errorf("%s: fetched while limited: %v", busy, err)
		}
	}
	limited := 0
	fake.refuse = func(_ string, r *http.Request) string {
		if limited++; limited%2 == 1 {
			return "rateLimitExceeded"
		}
		return ""
	}
	s.Run(t, d, "drive", cur)
	if s.Doc("drive", "f-pricing") == nil || !canRead(s, "ben@acme.com", "enterprise plan") {
		t.Error("the pricing sheet was removed though ben can open it")
	}
	if doc := s.Doc("drive", "f-roadmap"); doc == nil || !strings.Contains(doc.Text, "Q2") {
		t.Errorf("roadmap after the limits passed: %+v", doc)
	}
}

// A spreadsheet Drive won't export whole, being too large, keeps its first
// tab, which a CSV export gives.
func TestSheetTooLargeAsAWorkbookKeepsItsFirstTab(t *testing.T) {
	w := driveWorld()
	fake := newFakeGoogle(t, func() *gWorld { return w })
	fake.refuse = func(_ string, r *http.Request) string {
		if strings.HasSuffix(r.URL.Query().Get("mimeType"), "spreadsheetml.sheet") {
			return "exportSizeLimitExceeded"
		}
		return ""
	}
	s := conformance.NewSink()
	s.Run(t, fake.drive(t, map[string]any{"users": []string{"ben@acme.com"}}), "drive", "")
	if doc := s.Doc("drive", "f-budget"); doc == nil || doc.Text != "Laptops 12000" {
		t.Errorf("the budget sheet: %+v", doc)
	}
}
