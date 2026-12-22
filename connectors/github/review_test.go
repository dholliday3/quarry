package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

// A repository made private must stop being public at once, not when its
// pages come round later in the run.
func TestNarrowedRepositoryIsHiddenAtTheStart(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	if !slices.Equal(sink.Docs["gh"]["acme/web#1"].ACL, []string{acl.Public}) {
		t.Fatal("web should start public")
	}
	m.edit(func(w *world) { w.Repos[1].Visibility = "private"; w.Repos[1].Collaborators = []string{"alice"} })
	b, err := c.NextBatch(context.Background(), cur)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Apply("gh", b.Events); err != nil {
		t.Fatal(err)
	}
	if d := sink.Docs["gh"]["acme/web#1"]; d != nil && slices.Contains(d.ACL, acl.Public) {
		t.Fatal("after the run's first batch the now-private repository is still public")
	}
	runAll(t, c, sink, b.Cursor)
	d := sink.Docs["gh"]["acme/web#1"]
	if d == nil || !sink.Principal("alice@acme.com").CanSee(d.ACL) || sink.Principal("bob@acme.com").CanSee(d.ACL) {
		t.Fatalf("after the run: %+v", d)
	}
}

// One repository the token cannot list issues of must not freeze the rest.
func TestUnreadableRepositoryIsSkipped(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	f.forbidIssues.Store("Api")
	m.edit(func(w *world) { w.Repos[0].Collaborators = []string{"alice", "bob"} })
	_, cur = runAll(t, c, sink, cur)
	if _, ok := sink.Docs["gh"]["acme/api#1"]; !ok {
		t.Error("the unreadable repository lost what was indexed")
	}
	if got := members(sink, RepoGroup(c.host, "acme", "api")); !slices.Equal(got, []string{"alice@acme.com", "bob@acme.com"}) {
		t.Errorf("memberships stopped updating: %v", got)
	}
	m.edit(func(w *world) {
		w.Repos[1].Issues[0].Body = "now mentions kestrel"
		w.Repos[1].Issues[0].Updated = time.Now().Unix()
	})
	runAll(t, c, sink, cur)
	if !strings.Contains(sink.Docs["gh"]["acme/web#1"].Text, "kestrel") {
		t.Error("other repositories stopped updating")
	}
}

// GitHub refuses the later pages of a long issue list by number alone; they
// are read by the cursor it gives. A listing it refuses whatever is asked
// leaves that repository as it was and goes on to the others.
func TestLongIssueListIsReadByCursor(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	f.maxPage = 1
	c := f.connector(t, map[string]any{"prune_hours": 0})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	if got := docIDs(sink); len(got) != 7 {
		t.Fatalf("indexed %v, want all 7", got)
	}
	f.failList = func(r *http.Request) int {
		if strings.Contains(r.URL.Path, "/Api/") {
			return http.StatusUnprocessableEntity
		}
		return 0
	}
	m.edit(func(w *world) { w.Repos[1].Issues = nil })
	_, cur = runAll(t, c, sink, cur)
	if got := docIDs(sink); len(got) != 6 || !strings.Contains(pruneOf(t, cur).Error, "acme/api") {
		t.Errorf("after one repository's listing was refused: %v, prune error %q", got, pruneOf(t, cur).Error)
	}
}

// Fetch must not follow a transferred issue into another repository.
func TestFetchRefusesATransferredIssue(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) { w.Repos[1].Issues[0].MovedTo = "acme/Api/issues/2" })
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	if _, err := c.Fetch(context.Background(), "acme/web#1"); !errors.Is(err, connector.ErrGone) {
		t.Errorf("fetch of a transferred issue: %v", err)
	}
	d, err := c.Fetch(context.Background(), "acme/api#2")
	if err != nil || !slices.Equal(d.ACL, []string{RepoGroup(c.host, "acme", "api")}) {
		t.Errorf("fetch: %+v %v", d.ACL, err)
	}
}

// An issue deleted while a reconciling run pages through the listing
// shifts the next pages; the live issue it pushes back must not be removed.
func TestShiftedListingDoesNotRemoveALiveIssue(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"repos": []string{"api"}})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	f.onList = func(r *http.Request) {
		if r.URL.Query().Get("page") == "2" && r.URL.Query().Get("sort") == "created" {
			m.edit(func(w *world) {
				if w.Repos[0].Issues[0].Number == 1 {
					w.Repos[0].Issues = w.Repos[0].Issues[1:]
				}
			})
		}
	}
	c.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
	_, cur = runAll(t, c, sink, cur)
	// Issue 1 was listed before it went, so it waits for the next
	// reconciling run; issue 3, pushed back unlisted, must stay.
	if _, ok := sink.Docs["gh"]["acme/api#3"]; !ok {
		t.Fatalf("a live issue was removed: %v", docIDs(sink))
	}
	f.onList = nil
	c.now = func() time.Time { return time.Now().Add(14 * time.Hour) }
	runAll(t, c, sink, cur)
	if got := docIDs(sink); !slices.Equal(got, []string{"acme/api#2", "acme/api#3", "acme/api#4", "acme/api#5"}) {
		t.Errorf("after the next reconcile: %v", got)
	}
}

// An issue updated while a normal run pages through updates moves to the
// end of the listing; the issue it shifts must still be read.
func TestUpdateDuringARunSkipsNothing(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"repos": []string{"api"}, "reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	now := time.Now().Unix()
	m.edit(func(w *world) {
		for i := range w.Repos[0].Issues {
			w.Repos[0].Issues[i].Body = fmt.Sprintf("edit %d", i+1)
			w.Repos[0].Issues[i].Updated = now + int64(i)
		}
	})
	lists := 0
	f.onList = func(r *http.Request) {
		if lists++; lists == 2 {
			m.edit(func(w *world) { w.Repos[0].Issues[0].Updated = now + 30 })
		}
	}
	runAll(t, c, sink, cur)
	for i := 1; i <= 5; i++ {
		if d := sink.Docs["gh"][fmt.Sprintf("acme/api#%d", i)]; !strings.Contains(d.Text, fmt.Sprintf("edit %d", i)) {
			t.Errorf("issue %d not re-read: %q", i, d.Text)
		}
	}
}

func TestEditedCommentIsReread(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) {
		w.Repos[1].Issues[0].Comments = []fakeComment{{User: "bob", Body: "first thoughts", Created: base}}
	})
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	// Editing a comment leaves the issue's update time alone.
	m.edit(func(w *world) {
		w.Repos[1].Issues[0].Comments[0].Body = "second thoughts about the osprey"
		w.Repos[1].Issues[0].Comments[0].Updated = time.Now().Unix()
	})
	runAll(t, c, sink, cur)
	if !strings.Contains(sink.Docs["gh"]["acme/web#1"].Text, "osprey") {
		t.Errorf("edited comment: %q", sink.Docs["gh"]["acme/web#1"].Text)
	}
}

func TestIssuesTurnedOffReadsPullRequests(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := &mutable{w: world{Owner: "acme", Org: true, Repos: []fakeRepo{{Name: "svc", Visibility: "public", NoIssues: true, Issues: []fakeIssue{
		{Number: 1, Title: "Add cache", Body: "adds a cache", User: "bob", State: "closed", PR: true, Merged: true, Created: base, Updated: base,
			Comments: []fakeComment{{User: "alice", Body: "looks good, ship the egret cache", Created: base}}},
		{Number: 2, Title: "Fix typo", Body: "typo", User: "bob", State: "open", PR: true, Created: base + 1, Updated: base + 1},
		{Number: 3, Title: "Docs", Body: "docs", User: "bob", State: "open", PR: true, Created: base + 2, Updated: base + 2},
	}}}}}
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	d := sink.Docs["gh"]["acme/svc#1"]
	if len(sink.Docs["gh"]) != 3 || d == nil || !strings.Contains(d.Text, "Pull request #1 in acme/svc, merged") || !strings.Contains(d.Text, "egret") {
		t.Fatalf("pull requests: %v %+v", docIDs(sink), d)
	}
	m.edit(func(w *world) {
		w.Repos[0].Issues[1].Body = "typo fixed in kestrel"
		w.Repos[0].Issues[1].Updated = time.Now().Unix()
	})
	c.now = func() time.Time { return time.Now().Add(7 * time.Hour) }
	runAll(t, c, sink, cur)
	if len(sink.Docs["gh"]) != 3 || !strings.Contains(sink.Docs["gh"]["acme/svc#2"].Text, "kestrel") {
		t.Errorf("after a reconciling run: %v", docIDs(sink))
	}
}

func TestNewestCommentsAreKept(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) {
		var cs []fakeComment
		for i := 1; i <= maxComments+3; i++ {
			cs = append(cs, fakeComment{User: "bob", Body: fmt.Sprintf("comment number %d", i), Created: base})
		}
		w.Repos = w.Repos[1:2]
		w.Repos[0].Issues[0].Comments = cs
	})
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	c.perPage = 50
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	text := sink.Docs["gh"]["acme/web#1"].Text
	if strings.Contains(text, "comment number 3\n") || strings.HasSuffix(text, "comment number 3") ||
		!strings.Contains(text, fmt.Sprintf("comment number %d", maxComments+3)) || strings.Count(text, "Comment by") != maxComments {
		t.Errorf("kept %d comments; newest kept: %v", strings.Count(text, "Comment by"), strings.Contains(text, fmt.Sprintf("comment number %d", maxComments+3)))
	}
}

func TestAnotherAccountsTokenIsRefusedForAUser(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) { w.Org = false; w.Owner = "alice"; w.Me = "mallory" })
	f := newFake(t, m.get)
	if _, err := f.connector(t, nil).NextBatch(context.Background(), ""); err == nil || !strings.Contains(err.Error(), "own token") {
		t.Errorf("error: %v", err)
	}
}

func TestEmptyListingRemovesNothing(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) { w.Repos = nil })
	if _, err := c.NextBatch(context.Background(), cur); err == nil {
		t.Error("a listing with no repositories should fail the run")
	}
	if len(sink.Docs["gh"]) != 7 {
		t.Errorf("documents: %v", docIDs(sink))
	}
}
