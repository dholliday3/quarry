package intercom

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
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

func newWorld(base int64) *mutable {
	w := world{App: "app1",
		Admins: []fakeAdmin{{1, "Alice", "alice@acme.com"}, {2, "Bob", "bob@acme.com"}, {3, "Carol", ""}},
		Teams:  []fakeTeam{{10, "Billing", []int{2}}},
	}
	for i := 1; i <= 5; i++ {
		w.Convs = append(w.Convs, fakeConv{ID: strconv.Itoa(i), Created: base + int64(i), Updated: base + int64(i),
			Subject: "Question " + strconv.Itoa(i), Body: "<p>body of conversation " + strconv.Itoa(i) + "</p>", Customer: "Zoe", State: "open"})
	}
	w.Convs[1].TeamID = 10
	w.Convs[2].AdminID = 1
	w.Convs[0].Parts = []fakePart{{Type: "comment", Body: "We refunded the heron plan.", Created: base + 1, Author: "Alice"},
		{Type: "note", Body: "Customer is a churn risk", Created: base + 1, Author: "Bob"}}
	w.Articles = []fakeArticle{{ID: "7", Title: "Refunds", Body: "<h1>Refunds</h1><p>How refunds work.</p>", State: "published", Author: 1, Updated: base},
		{ID: "8", Title: "Draft", Body: "<p>unfinished</p>", State: "draft", Author: 2, Updated: base}}
	return &mutable{w: w}
}

func runAll(t *testing.T, c *Connector, sink *conformance.Sink, cursor string) (conformance.Stats, string) {
	t.Helper()
	st, cur, _ := sink.Run(t, c, "ic", cursor)
	return st, cur
}

func ids(sink *conformance.Sink) []string {
	var out []string
	for id := range sink.Docs["ic"] {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func doc(sink *conformance.Sink, prefix string) *conformance.Stored {
	for id, d := range sink.Docs["ic"] {
		if strings.HasPrefix(id, prefix) || strings.HasSuffix(id, ":"+prefix) {
			return d
		}
	}
	return nil
}

func members(sink *conformance.Sink, group string) []string {
	var out []string
	for e := range sink.Groups["ic"][group] {
		out = append(out, e)
	}
	sort.Strings(out)
	return out
}

func TestConversationsAndArticles(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	if n := len(sink.Docs["ic"]); n != 7 {
		t.Fatalf("documents: %v", ids(sink))
	}
	d := doc(sink, "1")
	if d == nil || !strings.Contains(d.Text, "Subject: Question 1") || !strings.Contains(d.Text, "body of conversation 1") ||
		!strings.Contains(d.Text, "Alice on ") || !strings.Contains(d.Text, "Bob (internal note)") || strings.Contains(d.Text, "<p>") {
		t.Fatalf("conversation text: %+v", d)
	}
	if d.Title != "Question 1" || d.Author != "Zoe" {
		t.Errorf("title %q author %q", d.Title, d.Author)
	}
	ws := WorkspaceGroup("app1")
	if !slices.Equal(d.ACL, []string{ws}) {
		t.Errorf("conversation ACL: %v", d.ACL)
	}
	if got := members(sink, ws); !slices.Equal(got, []string{"alice@acme.com", "bob@acme.com"}) {
		t.Errorf("teammates: %v", got)
	}
	if a := sink.Docs["ic"]["article:7"]; a == nil || !slices.Equal(a.ACL, []string{acl.Public}) || !strings.Contains(a.Text, "How refunds work") || a.Author != "Alice" {
		t.Errorf("published article: %+v", a)
	}
	if a := sink.Docs["ic"]["article:8"]; a == nil || !slices.Equal(a.ACL, []string{ws}) {
		t.Errorf("draft article: %+v", a)
	}
	if sink.Principal("zoe@customer.example").CanSee(d.ACL) {
		t.Error("a customer can read a conversation")
	}
}

func TestAssignedAccess(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	sink := conformance.NewSink()
	runAll(t, f.connector(t, map[string]any{"conversation_access": "assigned"}), sink, "")
	team := TeamGroup("app1", "10")
	if d := doc(sink, "2"); !slices.Equal(d.ACL, []string{team}) {
		t.Errorf("team-assigned ACL: %v", d.ACL)
	}
	if got := members(sink, team); !slices.Equal(got, []string{"bob@acme.com"}) {
		t.Errorf("team members: %v", got)
	}
	if d := doc(sink, "3"); !slices.Equal(d.ACL, []string{AdminGroup("app1", "1")}) ||
		!sink.Principal("alice@acme.com").CanSee(d.ACL) || sink.Principal("bob@acme.com").CanSee(d.ACL) {
		t.Errorf("admin-assigned ACL: %v", d.ACL)
	}
	if d := doc(sink, "4"); !slices.Equal(d.ACL, []string{WorkspaceGroup("app1")}) {
		t.Errorf("unassigned ACL: %v", d.ACL)
	}
	if !sink.Principal("bob@acme.com").CanSee(doc(sink, "2").ACL) || sink.Principal("alice@acme.com").CanSee(doc(sink, "2").ACL) {
		t.Error("only the billing team reads its conversation")
	}
}

func TestIncrementalRunsAndReconcile(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	before := f.count("GET conversations/2")
	st, cur := runAll(t, c, sink, cur)
	if st.Upserted != 0 || f.count("GET conversations/2") != before {
		t.Errorf("a run with nothing new read %d conversations, changed %d", f.count("GET conversations/2")-before, st.Upserted)
	}
	m.edit(func(w *world) {
		w.Convs[3].Parts = append(w.Convs[3].Parts, fakePart{Type: "comment", Body: "Shipped the kestrel fix.", Created: time.Now().Unix(), Author: "Bob"})
		w.Convs[3].Updated = time.Now().Unix()
		w.Convs = append(w.Convs[:1], w.Convs[2:]...) // conversation 2 deleted
	})
	_, cur = runAll(t, c, sink, cur)
	if !strings.Contains(doc(sink, "4").Text, "kestrel") {
		t.Error("an updated conversation was not read again")
	}
	if doc(sink, "2") == nil {
		t.Fatal("a normal run should not list every conversation")
	}
	c.now = func() time.Time { return time.Now().Add(25 * time.Hour) }
	runAll(t, c, sink, cur)
	if doc(sink, "2") != nil || len(sink.Docs["ic"]) != 6 {
		t.Errorf("after reconciling: %v", ids(sink))
	}
}

// Conversations created in the same second straddle pages of the
// reconciling listing; none of them may be removed.
func TestReconcileAcrossASecond(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) {
		for i := range w.Convs {
			w.Convs[i].Created = base // all in one second
		}
	})
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 0, "articles": false})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	runAll(t, c, sink, cur)
	if len(sink.Docs["ic"]) != 5 {
		t.Errorf("after reconciling: %v", ids(sink))
	}
}

func TestEmptyListingRemovesNothing(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 0})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) {
		w.Convs = nil
		w.Articles[0].Title = "Refunds, revised"
		w.Articles[0].Updated = time.Now().Unix()
	})
	runAll(t, c, sink, cur)
	if len(sink.Docs["ic"]) != 7 || sink.Docs["ic"]["article:7"].Title != "Refunds, revised" {
		t.Errorf("an empty conversation listing should remove nothing and let the run go on: %v", ids(sink))
	}
}

func TestBulkSecondIsLeftAlone(t *testing.T) {
	defer func(n int) { maxCarry = n }(maxCarry)
	maxCarry = 3
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	m.edit(func(w *world) {
		for i := 6; i <= 11; i++ {
			w.Convs = append(w.Convs, fakeConv{ID: strconv.Itoa(i), Created: base, Updated: base, Subject: "Bulk", Body: "imported", Customer: "Zoe"})
		}
		for i := range w.Convs {
			if i < 5 {
				w.Convs[i].Created = base
			}
		}
		w.Convs = append(w.Convs, fakeConv{ID: "12", Created: base + 9, Updated: base + 9, Subject: "Later", Body: "later", Customer: "Zoe"})
	})
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 0, "articles": false})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) { w.Convs = w.Convs[:len(w.Convs)-1] }) // 12 deleted
	runAll(t, c, sink, cur)
	if len(sink.Docs["ic"]) != 11 || doc(sink, "12") != nil {
		t.Errorf("after reconciling: %v", ids(sink))
	}
}

func TestAccessModeChange(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	sink := conformance.NewSink()
	_, cur := runAll(t, f.connector(t, map[string]any{"conversation_access": "workspace"}), sink, "")
	if d := doc(sink, "2"); d == nil || !sink.Principal("alice@acme.com").CanSee(d.ACL) {
		t.Fatalf("workspace access: %+v", d)
	}
	// A source that never set conversation_access ran as workspace before
	// assigned became the default; its next run narrows.
	c := f.connector(t, nil)
	b, err := c.NextBatch(context.Background(), cur)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Apply("ic", b.Events); err != nil {
		t.Fatal(err)
	}
	if d := doc(sink, "2"); d != nil && sink.Principal("alice@acme.com").CanSee(d.ACL) {
		t.Fatal("after switching to assigned, the billing conversation is still open to everyone")
	}
	runAll(t, c, sink, b.Cursor)
	if d := doc(sink, "2"); d == nil || !slices.Equal(d.ACL, []string{TeamGroup("app1", "10")}) {
		t.Errorf("after the run: %+v", d)
	}
}

func TestDepartedTeammateLosesAccess(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"conversation_access": "assigned"})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) { w.Admins = w.Admins[1:] }) // Alice leaves
	runAll(t, f.connector(t, map[string]any{"conversation_access": "assigned"}), sink, cur)
	if d := doc(sink, "3"); sink.Principal("alice@acme.com").CanSee(d.ACL) {
		t.Error("a departed teammate still reads the conversation assigned to them")
	}
}

func TestUnlistedArticleIsReadBeforeRemoval(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, nil)
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	m.edit(func(w *world) {
		w.Articles[0].Unlisted = true
		w.Articles = w.Articles[:1] // the draft is deleted
	})
	runAll(t, c, sink, cur)
	if sink.Docs["ic"]["article:7"] == nil || sink.Docs["ic"]["article:8"] != nil {
		t.Errorf("articles: %v", ids(sink))
	}
}

func TestTurningATypeOffRemovesIt(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	sink := conformance.NewSink()
	_, cur := runAll(t, f.connector(t, nil), sink, "")
	runAll(t, f.connector(t, map[string]any{"articles": false}), sink, cur)
	if len(sink.Docs["ic"]) != 5 || sink.Docs["ic"]["article:7"] != nil {
		t.Errorf("documents: %v", ids(sink))
	}
}

func TestRateLimitIsWaitedOut(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	c := f.connector(t, nil)
	var waited []time.Duration
	c.sleep = func(_ context.Context, d time.Duration) error { waited = append(waited, d); return nil }
	f.rateLimitOnce.Store(true)
	sink := conformance.NewSink()
	runAll(t, c, sink, "")
	if len(waited) != 1 || waited[0] <= 0 || waited[0] > 5*time.Second || len(sink.Docs["ic"]) != 7 {
		t.Errorf("waits %v, documents %v", waited, ids(sink))
	}
}

func TestFetch(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	c := f.connector(t, nil)
	d, err := c.Fetch(context.Background(), ConversationID(base+1, "1"))
	if err != nil || !strings.Contains(d.Text, "heron") {
		t.Fatalf("fetch: %v %q", err, d.Text)
	}
	for _, id := range []string{ConversationID(base+2, "1"), ConversationID(base+1, "99"), "article:99", "conversation:x", "nope"} {
		if _, err := c.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %s: %v", id, err)
		}
	}
}

// The server shares one connector between concurrent live reads.
func TestConcurrentFetches(t *testing.T) {
	base := time.Now().Unix() - 3600
	f := newFake(t, newWorld(base).get)
	c := f.connector(t, nil)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if _, err := c.Fetch(context.Background(), ConversationID(base+1, "1")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

func TestConfigIsChecked(t *testing.T) {
	for _, cfg := range []string{
		`{}`,
		`{"token": "t", "region": "mars"}`,
		`{"token": "t", "conversations": false, "articles": false}`,
		`{"token": "t", "conversation_access": "everyone"}`,
		`{"token": "t", "reconcile_hours": -1}`,
		`{"token": "t", "api_url": "https://evil.example/"}`,
		`{"token": "t", "conversation_acess": "assigned"}`,
		`{"token": "t", "reconcile_hours": 9999999}`,
		`{"token": "t", "prune_hours": 8761}`,
	} {
		if _, err := New(json.RawMessage(cfg), connector.Env{}); err == nil {
			t.Errorf("accepted %s", cfg)
		}
	}
	if c, err := New(json.RawMessage(`{"token": "t", "region": "EU"}`), connector.Env{}); err != nil || c.(*Connector).api != "https://api.eu.intercom.io/" {
		t.Errorf("eu region: %v", err)
	}
}

// A conversation listed as changed but gone when read is removed in that
// run, not kept until the next reconcile.
func TestConversationGoneWhenReadIsRemoved(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	c := f.connector(t, map[string]any{"reconcile_hours": 24})
	sink := conformance.NewSink()
	_, cur := runAll(t, c, sink, "")
	if doc(sink, "4") == nil {
		t.Fatal("conversation 4 was not indexed")
	}
	m.edit(func(w *world) {
		w.Convs[3].Updated = time.Now().Unix()
		w.Convs[3].Gone = true
	})
	st, _ := runAll(t, c, sink, cur)
	if doc(sink, "4") != nil || st.Deleted != 1 {
		t.Errorf("a conversation gone when read stays: %+v, %v", st, ids(sink))
	}
}

// The server's prune_hours applies to sources that do not set their own;
// a source's own value wins, under either name, prune_hours over
// reconcile_hours.
func TestPruneHoursDefault(t *testing.T) {
	env := connector.Env{PruneHours: map[string]int{"intercom": 3}}
	for cfg, want := range map[string]time.Duration{
		`{"token": "t"}`:                                         3 * time.Hour,
		`{"token": "t", "reconcile_hours": 0}`:                   0,
		`{"token": "t", "reconcile_hours": 7}`:                   7 * time.Hour,
		`{"token": "t", "prune_hours": 5}`:                       5 * time.Hour,
		`{"token": "t", "prune_hours": 5, "reconcile_hours": 7}`: 5 * time.Hour,
	} {
		c, err := New(json.RawMessage(cfg), env)
		if err != nil || c.(*Connector).prune != want {
			t.Errorf("%s: prune %v, %v; want %v", cfg, c.(*Connector).prune, err, want)
		}
	}
	if c, err := New(json.RawMessage(`{"token": "t"}`), connector.Env{}); err != nil || c.(*Connector).prune != 24*time.Hour {
		t.Errorf("no server default: %v, %v", c.(*Connector).prune, err)
	}
}

// Assigned is the default; the server's setting applies to sources that
// set none, and a source's own workspace setting is warned about.
func TestAccessDefaults(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	sink := conformance.NewSink()
	runAll(t, f.connector(t, nil), sink, "")
	if d := doc(sink, "2"); !slices.Equal(d.ACL, []string{TeamGroup("app1", "10")}) {
		t.Errorf("default access: %v", d.ACL)
	}
	build := func(cfg string, access string) (*Connector, string) {
		var logs strings.Builder
		env := connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true, IntercomConversationAccess: access,
			Log: slog.New(slog.NewTextHandler(&logs, nil))}
		c, err := New(json.RawMessage(`{"token": "tok", "api_url": "`+f.srv.URL+`/"`+cfg+`}`), env)
		if err != nil {
			t.Fatal(err)
		}
		return c.(*Connector), logs.String()
	}
	for _, c := range []struct {
		cfg, server string
		assigned    bool
		warned      bool
	}{
		{"", "", true, false},
		{"", "assigned", true, false},
		{"", "workspace", false, false}, // the server warns once, at start
		{`, "conversation_access": "workspace"`, "assigned", false, true},
		{`, "conversation_access": "assigned"`, "workspace", true, false},
	} {
		got, logs := build(c.cfg, c.server)
		if got.assigned != c.assigned || strings.Contains(logs, "security opt-in") != c.warned {
			t.Errorf("config %q, server %q: assigned %v, logs %q", c.cfg, c.server, got.assigned, logs)
		}
	}
}

// A source started over (its config changed, its cursor cleared) in
// assigned mode hides what it indexed before until it is read again, as
// those conversations may carry an earlier config's wider ACL.
func TestStartedOverHidesConversations(t *testing.T) {
	base := time.Now().Unix() - 3600
	m := newWorld(base)
	f := newFake(t, m.get)
	sink := conformance.NewSink()
	runAll(t, f.connector(t, map[string]any{"conversation_access": "workspace"}), sink, "")
	c := f.connector(t, nil)
	b, err := c.NextBatch(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Apply("ic", b.Events); err != nil {
		t.Fatal(err)
	}
	if d := doc(sink, "2"); d != nil && sink.Principal("alice@acme.com").CanSee(d.ACL) {
		t.Fatal("after starting over in assigned mode, the billing conversation is still open to everyone")
	}
	runAll(t, c, sink, b.Cursor)
	if d := doc(sink, "2"); d == nil || !slices.Equal(d.ACL, []string{TeamGroup("app1", "10")}) {
		t.Errorf("after the run: %+v", d)
	}
}

// Plain text keeps what stands in angle brackets, HTML loses its tags, and a
// title is cut by characters even where there is no space to cut at.
func TestTextAndTitles(t *testing.T) {
	for in, want := range map[string]string{
		"From: Bob Lee <bob@example.com>\nx<y and done": "From: Bob Lee <bob@example.com>\nx<y and done",
		"<p>Fish &amp; chips</p>":                       "Fish & chips",
		"Fish &amp; chips":                              "Fish & chips",
	} {
		if got := text(in); got != want {
			t.Errorf("text(%q) = %q, want %q", in, got, want)
		}
	}
	japanese := strings.Repeat("返金", 50)
	for in, want := range map[string]string{
		"short":                     "short",
		strings.Repeat("word ", 30): strings.TrimSpace(strings.Repeat("word ", 15)) + " word…",
		japanese:                    string([]rune(japanese)[:80]) + "…",
		"https://x.io/" + strings.Repeat("a", 90): "https://x.io/" + strings.Repeat("a", 67) + "…",
	} {
		if got := shorten(in, 80); got != want {
			t.Errorf("shorten(%q) = %q, want %q", in, got, want)
		}
	}
}

// An article's body is HTML whatever it starts with.
func TestArticleBodiesAreHTML(t *testing.T) {
	c := &Connector{}
	for in, want := range map[string]string{
		"Welcome to <b>Acme</b><br>Start here":                    "Welcome to Acme\nStart here",
		`<section class="x"><u>Refunds</u> take 5 days</section>`: "Refunds take 5 days",
		"<!-- draft --><p>Fish &amp; chips</p><figure>x</figure>": "Fish & chips\nx",
	} {
		if got := c.articleDoc(&roster{}, article{ID: "1", Body: in}).Text; got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
