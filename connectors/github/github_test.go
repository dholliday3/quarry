package github

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
	"github.com/dholliday3/quarry/internal/connutil"
)

// mutable is a world a test changes between runs.
type mutable struct {
	sync.Mutex
	w world
}

func (m *mutable) get() *world {
	m.Lock()
	defer m.Unlock()
	b, _ := json.Marshal(m.w)
	var c world
	json.Unmarshal(b, &c)
	return &c
}

func (m *mutable) edit(fn func(w *world)) {
	m.Lock()
	defer m.Unlock()
	fn(&m.w)
}

func issues(base int64, n int) []fakeIssue {
	var out []fakeIssue
	for i := 1; i <= n; i++ {
		out = append(out, fakeIssue{Number: i, Title: "Issue " + string(rune('A'+i-1)), Body: "body of issue " + string(rune('a'+i-1)),
			User: "alice", State: "open", Created: base + int64(i), Updated: base + int64(i)})
	}
	return out
}

func newWorld(base int64) *mutable {
	return &mutable{w: world{Owner: "Acme", Org: true,
		Users:   []fakeUser{{Login: "alice", Email: "alice@acme.com", Name: "Alice"}, {Login: "bob", Email: "bob@acme.com"}, {Login: "ghost"}},
		Members: []string{"alice", "bob"},
		Repos: []fakeRepo{
			{Name: "Api", Visibility: "private", Collaborators: []string{"alice", "ghost"}, Issues: issues(base, 5)},
			{Name: "web", Visibility: "public", Issues: issues(base, 1)},
			{Name: "handbook", Visibility: "internal", Issues: issues(base, 1)},
		}}}
}

// runAll runs the connector to the end of a run and applies its events.
func runAll(t *testing.T, c *Connector, sink *conformance.Sink, cursor string) (conformance.Stats, string) {
	t.Helper()
	st, cur, _ := sink.Run(t, c, "gh", cursor)
	return st, cur
}

func members(sink *conformance.Sink, group string) []string {
	var out []string
	for e := range sink.Groups["gh"][group] {
		out = append(out, e)
	}
	sort.Strings(out)
	return out
}

func docIDs(sink *conformance.Sink) []string {
	var ids []string
	for id := range sink.Docs["gh"] {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func TestPermissionsFollowRepositoryVisibility(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	runAll(t, c, sink, "")

	if got := docIDs(sink); len(got) != 7 || got[0] != "acme/api#1" {
		t.Fatalf("documents: %v", got)
	}
	d := sink.Docs["gh"]["acme/api#3"]
	repo := RepoGroup(c.host, "acme", "api")
	if !slices.Equal(d.ACL, []string{repo}) {
		t.Errorf("private repo ACL: %v", d.ACL)
	}
	if !strings.Contains(d.Text, "body of issue c") || !strings.Contains(d.Text, "Issue #3 in Acme/Api, open") {
		t.Errorf("text: %q", d.Text)
	}
	// Collaborators without an email cannot be matched; ghost is left out.
	if got := members(sink, repo); !slices.Equal(got, []string{"alice@acme.com"}) {
		t.Errorf("repo members: %v", got)
	}
	if acls := sink.Docs["gh"]["acme/web#1"].ACL; !slices.Equal(acls, []string{acl.Public}) {
		t.Errorf("public repo ACL: %v", acls)
	}
	org := OrgGroup(c.host, "acme")
	if acls := sink.Docs["gh"]["acme/handbook#1"].ACL; !slices.Equal(acls, []string{org}) {
		t.Errorf("internal repo ACL: %v", acls)
	}
	if got := members(sink, org); !slices.Equal(got, []string{"alice@acme.com", "bob@acme.com"}) {
		t.Errorf("org members: %v", got)
	}
	if !sink.Principal("bob@acme.com").CanSee(sink.Docs["gh"]["acme/handbook#1"].ACL) ||
		sink.Principal("bob@acme.com").CanSee(d.ACL) {
		t.Error("bob should read the internal repo and not the private one")
	}
}

func TestIncrementalRunsReadOnlyWhatChanged(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	before := f.count("repos/5")
	st, cur := runAll(t, c, sink, cur)
	if st.Upserted != 0 {
		t.Errorf("a run with nothing new changed %d documents", st.Upserted)
	}
	m.edit(func(w *world) {
		w.Repos[0].Issues[3].Body = "edited body mentions kestrel"
		w.Repos[0].Issues[3].Updated = time.Now().Unix()
	})
	st, cur = runAll(t, c, sink, cur)
	if st.Upserted != 1 || !strings.Contains(sink.Docs["gh"]["acme/api#4"].Text, "kestrel") {
		t.Errorf("edit: %+v", st)
	}
	// A deleted issue is removed only by a reconciling run.
	m.edit(func(w *world) { w.Repos[0].Issues = w.Repos[0].Issues[1:] })
	runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#1"]; !ok {
		t.Fatal("a normal run should not list every issue")
	}
	c.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
	runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#1"]; ok {
		t.Error("a reconciling run should remove the deleted issue")
	}
	if len(sink.Docs["gh"]) != 6 {
		t.Errorf("reconciling removed too much: %v", docIDs(sink))
	}
	_ = before
}

func TestVisibilityChangeRereadsTheRepository(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	// Made public: no issue's update time changes, yet every document of
	// the repository must carry the new ACL, and its group be emptied.
	m.edit(func(w *world) { w.Repos[0].Visibility = "public" })
	runAll(t, c, sink, cur)
	for _, n := range []string{"1", "5"} {
		if acls := sink.Docs["gh"]["acme/api#"+n].ACL; !slices.Equal(acls, []string{acl.Public}) {
			t.Errorf("issue %s ACL after going public: %v", n, acls)
		}
	}
	if got := members(sink, RepoGroup(c.host, "acme", "api")); len(got) != 0 {
		t.Errorf("the old group keeps members: %v", got)
	}
}

func TestRemovedRepositoriesAndScope(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) { w.Repos = w.Repos[1:] })
	runAll(t, c, sink, cur)
	for _, id := range docIDs(sink) {
		if strings.HasPrefix(id, "acme/api#") {
			t.Errorf("a removed repository's issue remains: %s", id)
		}
	}
	// repos limits the run.
	only := f.connector(t, map[string]any{"repos": []string{"WEB"}})
	sink = conformance.NewSink()
	runAll(t, only, sink, "")
	if got := docIDs(sink); !slices.Equal(got, []string{"acme/web#1"}) {
		t.Errorf("scoped run: %v", got)
	}
}

func TestPullRequestsIssuesAndComments(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := &mutable{w: world{Owner: "acme", Org: true, Repos: []fakeRepo{{Name: "api", Visibility: "public", Issues: []fakeIssue{
		{Number: 1, Title: "Crash", Body: "it crashes", User: "alice", State: "closed", Created: base, Updated: base,
			Comments: []fakeComment{{User: "bob", Body: "fixed by bumping the heron library", Created: base}}},
		{Number: 2, Title: "Fix crash", Body: "bump", User: "bob", State: "closed", PR: true, Merged: true, Created: base + 1, Updated: base + 1},
	}}}}}
	f := newFake(t, m.get)
	sink := conformance.NewSink()
	runAll(t, f.connector(t, nil), sink, "")
	if d := sink.Docs["gh"]["acme/api#1"]; !strings.Contains(d.Text, "Comment by bob") || !strings.Contains(d.Text, "heron") {
		t.Errorf("comments: %q", d.Text)
	}
	if d := sink.Docs["gh"]["acme/api#2"]; !strings.Contains(d.Text, "Pull request #2 in acme/api, merged") || d.Author != "bob" {
		t.Errorf("pull request: %+v", d)
	}
	sink = conformance.NewSink()
	runAll(t, f.connector(t, map[string]any{"include_prs": false, "include_comments": false}), sink, "")
	if got := docIDs(sink); !slices.Equal(got, []string{"acme/api#1"}) || strings.Contains(sink.Docs["gh"]["acme/api#1"].Text, "heron") {
		t.Errorf("issues only, no comments: %v", got)
	}
}

func TestRateLimitIsWaitedOut(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	c := f.connector(t, nil)
	var waited []time.Duration
	// go-github refuses requests itself until the reset, so really wait.
	c.sleep = func(ctx context.Context, d time.Duration) error {
		waited = append(waited, d)
		return connutil.Sleep(ctx, d)
	}
	f.rateLimitOnce.Store(true)
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	if len(waited) != 1 || waited[0] <= 0 || waited[0] > 10*time.Second {
		t.Errorf("waits: %v", waited)
	}
	if len(sink.Docs["gh"]) != 7 {
		t.Errorf("documents after the wait: %v", docIDs(sink))
	}
}

func TestUnreadableCollaboratorsHideThePrivateRepository(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	f.forbidCollaborators.Store(true)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	repo := RepoGroup(c.host, "acme", "api")
	if got := members(sink, repo); len(got) != 0 {
		t.Errorf("members: %v", got)
	}
	if sink.Principal("alice@acme.com").CanSee(sink.Docs["gh"]["acme/api#1"].ACL) {
		t.Error("without its collaborators nobody should see the private repository")
	}
}

func TestUserOwnerAndEmailsMap(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) { w.Org = false; w.Owner = "alice"; w.Repos = w.Repos[:1] })
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"emails": map[string]string{"Ghost": "Ghost@Acme.com"}})
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	if got := members(sink, RepoGroup(c.host, "alice", "api")); !slices.Equal(got, []string{"alice@acme.com", "ghost@acme.com"}) {
		t.Errorf("members: %v", got)
	}
}

func TestConfigIsChecked(t *testing.T) {
	for _, cfg := range []string{
		`{"owner": "acme"}`,
		`{"token": "t"}`,
		`{"token": "t", "owner": "acme/api"}`,
		`{"token": "t", "owner": "acme", "repos": ["acme/api"]}`,
		`{"token": "t", "owner": "acme", "include_issues": false, "include_prs": false}`,
		`{"token": "t", "owner": "acme", "emails": {"x": "not-an-email"}}`,
		`{"token": "t", "owner": "acme", "reconcile_hours": -1}`,
		`{"token": "t", "owner": "acme", "reconcile_hours": 9999999999999}`,
		`{"token": "t", "owner": "acme", "prune_hours": 8761}`,
		`{"token": "t", "owner": "acme", "prune_hours": -1, "reconcile_hours": 6}`,
		`{"token": "t", "owner": "acme", "repos": [" "]}`,
		`{"token": "t", "owner": "acme", "api_url": "https://evil.example/"}`,
		// A misspelt key would otherwise mean every repository.
		`{"token": "t", "owner": "acme", "repo": ["api"]}`,
	} {
		if _, err := New(json.RawMessage(cfg), connector.Env{}); err == nil {
			t.Errorf("accepted %s", cfg)
		}
	}
}

// A reconciling run moves the point the next run reads from, as a normal
// run does; otherwise every run after it reads again everything updated
// since the last normal run.
func TestReconcilingRunAdvancesSince(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	var st cursorState
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	old := "2020-01-01T00:00:00Z"
	for key := range st.Since {
		st.Since[key] = old
	}
	st.Prune = connector.PruneState{} // the next run prunes
	b, _ := json.Marshal(st)
	_, cur = runAll(t, c, sink, string(b))
	st = cursorState{}
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Since) == 0 {
		t.Fatal("no repository in the cursor")
	}
	for key, since := range st.Since {
		if since <= old {
			t.Errorf("%s: a reconciling run left Since at %s", key, since)
		}
	}
}

// A reconciling run that leaves some unlisted issues unread keeps Since
// where it was: the next normal run must still read those issues' updates.
func TestReconcilingRunWithUnreadIssuesKeepsSince(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"repos": []string{"api"}, "reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	var st cursorState
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	old := "2020-01-01T00:00:00Z"
	for key := range st.Since {
		st.Since[key] = old
		// More issues the connector knew of than a run reads one by one;
		// none of them is listed.
		for n := 1000; n <= 1000+maxVerify; n++ {
			st.known(key, n)
		}
	}
	st.Prune = connector.PruneState{} // the next run prunes
	b, _ := json.Marshal(st)
	_, cur = runAll(t, c, sink, string(b))
	st = cursorState{}
	if err := json.Unmarshal([]byte(cur), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Since) == 0 {
		t.Fatal("no repository in the cursor")
	}
	for key, since := range st.Since {
		if since != old {
			t.Errorf("%s: a reconciling run with unread issues moved Since to %s", key, since)
		}
	}
}

// The server's prune_hours applies to sources that do not set their own;
// a source's own value wins, under either name, prune_hours over
// reconcile_hours.
func TestPruneHoursDefault(t *testing.T) {
	env := connector.Env{PruneHours: map[string]int{"github": 2, "slack": 99}}
	for cfg, want := range map[string]time.Duration{
		`{"token": "t", "owner": "acme"}`:                                         2 * time.Hour,
		`{"token": "t", "owner": "acme", "reconcile_hours": 0}`:                   0,
		`{"token": "t", "owner": "acme", "reconcile_hours": 9}`:                   9 * time.Hour,
		`{"token": "t", "owner": "acme", "prune_hours": 4}`:                       4 * time.Hour,
		`{"token": "t", "owner": "acme", "prune_hours": 4, "reconcile_hours": 9}`: 4 * time.Hour,
	} {
		c, err := New(json.RawMessage(cfg), env)
		if err != nil || c.(*Connector).prune != want {
			t.Errorf("%s: prune %v, %v; want %v", cfg, c.(*Connector).prune, err, want)
		}
	}
	if c, err := New(json.RawMessage(`{"token": "t", "owner": "acme"}`), connector.Env{}); err != nil || c.(*Connector).prune != 6*time.Hour {
		t.Errorf("no server default: %v, %v", c.(*Connector).prune, err)
	}
}
