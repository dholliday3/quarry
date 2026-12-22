package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

func ts(base, offset int64) string { return fmt.Sprintf("%d.000100", base+offset) }

func baseWorld(base int64) *world {
	return &world{
		TeamID: "T1",
		URL:    "https://acme.slack.com/",
		Users: []fakeUser{
			{ID: "U1", Name: "ana", Email: "Ana@acme.com", RealName: "Ana Ruiz"},
			{ID: "U2", Name: "ben", Email: "ben@acme.com", RealName: "Ben Ode"},
			{ID: "U3", Name: "gus", Email: "guest@partner.com", RealName: "Gus Guest", Restricted: true},
			{ID: "B1", Name: "bot", Bot: true},
		},
		Channels: []fakeChannel{
			{ID: "C_GEN", Name: "general", Member: true},
			{ID: "C_RAND", Name: "random"},
			{ID: "G_EXEC", Name: "exec", Private: true, Member: true, Members: []string{"U2"}},
		},
		Messages: map[string][]fakeMsg{
			"C_GEN": {
				{TS: ts(base, -300), User: "U1", Text: "Where is the expense policy for travel?", Replies: []fakeMsg{
					{TS: ts(base, -250), User: "U2", Text: "<@U1> it's in the finance wiki, travel section"},
				}},
				{TS: ts(base, -200), User: "U2", Text: "Lunch is on the roof today"},
				{TS: ts(base, -100), User: "U2", Subtype: "channel_join", Text: "<@U2> has joined"},
			},
			"C_RAND": {{TS: ts(base, -90), User: "U1", Text: "random chatter"}},
			"G_EXEC": {{TS: ts(base, -50), User: "U2", Text: "Board deck: acquisition talks with Globex are confidential"}},
		},
	}
}

// shared is a world a test changes between runs.
type shared struct{ w *world }

func (s *shared) get() *world { return s.w }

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
	if d == nil {
		return false
	}
	p := acl.Anonymous()
	if email != "" {
		p = s.Principal(email)
	}
	return p.CanSee(d.ACL)
}

func TestThreadsChannelsAndPermissions(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	fake := newFake(t, sh.get)
	fake.rateLimitFirstHistory = true
	c := fake.connector(t, nil)
	s := conformance.NewSink()

	st, cur, batches := s.Run(t, c, "slack", "")
	// Directory, then #general and #exec; #random is skipped (bot not in it).
	if batches != 3 || st.Upserted != 3 || st.People != 3 {
		t.Fatalf("first run: %d batches, %+v", batches, st)
	}
	// One 429, retried; #general's three messages over two pages; #exec.
	if got := fake.historyCalls.Load(); got != 4 {
		t.Errorf("history calls %d, want 4", got)
	}
	thread := find(s, "expense policy")
	if thread == nil {
		t.Fatal("the thread was not indexed")
	}
	if !strings.HasPrefix(thread.Title, "#general: Where is the expense policy") {
		t.Errorf("title %q", thread.Title)
	}
	if !strings.HasPrefix(thread.URL, "https://acme.slack.com/archives/C_GEN/p") || thread.ExternalID != "C_GEN/"+ts(base, -300) {
		t.Errorf("url %q id %q", thread.URL, thread.ExternalID)
	}
	if !strings.Contains(thread.Text, "Ben Ode: @Ana Ruiz it's in the finance wiki") || thread.Author != "Ana Ruiz" {
		t.Errorf("thread text %q author %q", thread.Text, thread.Author)
	}
	if thread.UpdatedAt != base-250 {
		t.Errorf("updated at %d, want the last reply's time %d", thread.UpdatedAt, base-250)
	}
	if got := strings.Join(thread.ACL, ","); got != "group:slack:T1:members" {
		t.Errorf("public channel ACL %q", got)
	}
	if got := strings.Join(find(s, "globex").ACL, ","); got != "group:slack:G_EXEC" {
		t.Errorf("private channel ACL %q", got)
	}
	if got := s.Groups["slack"]["group:slack:T1:members"]; len(got) != 2 || !got["ana@acme.com"] || !got["ben@acme.com"] {
		t.Errorf("full members %v: guests and bots are left out", got)
	}
	if s.Names["guest@partner.com"] != "Gus Guest" {
		t.Errorf("people: %v", s.Names)
	}

	// Guests do not see public channels; only members see a private one.
	if canRead(s, "guest@partner.com", "expense policy") {
		t.Error("a guest reads a public channel")
	}
	if !canRead(s, "ana@acme.com", "expense policy") {
		t.Error("ana cannot read #general")
	}
	if canRead(s, "ana@acme.com", "globex") || !canRead(s, "ben@acme.com", "globex") {
		t.Error("only ben may read #exec")
	}
	if canRead(s, "", "lunch") {
		t.Error("anonymous reads #general")
	}
	if find(s, "has joined") != nil || find(s, "random chatter") != nil {
		t.Error("join messages and channels the bot is not in are not indexed")
	}

	// A second run picks up a new message and leaves the rest unchanged.
	fake.mu.Lock()
	sh.w.Messages["C_GEN"] = append(sh.w.Messages["C_GEN"], fakeMsg{TS: ts(base, -10), User: "U1", Text: "Reminder: submit Q4 receipts by Friday"})
	fake.mu.Unlock()
	st, cur, _ = s.Run(t, c, "slack", cur)
	if st.Upserted != 1 || st.Deleted != 0 {
		t.Errorf("second run: %+v", st)
	}
	if !canRead(s, "ana@acme.com", "q4 receipts") {
		t.Error("the new message was not indexed")
	}
	if !strings.Contains(cur, "C_GEN") {
		t.Errorf("cursor %s", cur)
	}
}

func TestErrorsAreReported(t *testing.T) {
	fake := newFake(t, func() *world { return baseWorld(time.Now().Unix()) })
	fake.token = "xoxb-right"
	raw, _ := json.Marshal(map[string]any{"token": "xoxb-wrong", "api_base": fake.srv.URL + "/api/"})
	bad, err := New(raw, connector.Env{HTTP: fake.srv.Client(), AllowCustomEndpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bad.NextBatch(context.Background(), ""); err == nil || !strings.Contains(err.Error(), "invalid_auth") {
		t.Errorf("got %v, want invalid_auth", err)
	}
}

func TestConfig(t *testing.T) {
	if _, err := New(json.RawMessage(`{"token":"x","api_base":"http://127.0.0.1:1/api"}`), connector.Env{}); err == nil {
		t.Error("a custom api_base needs AllowCustomEndpoints")
	}
	for _, cfg := range []string{`{"token":"x"}`, `{"token":"x","api_base":"https://slack.com/api/"}`, `{"token":"x","api_base":"https://slack.com/api"}`,
		`{"token":"x","signing_secret":"env:QUARRY_SOURCE_SLACK_SIGNING","group_namespaces":["files"]}`} {
		if _, err := New(json.RawMessage(cfg), connector.Env{}); err != nil {
			t.Errorf("%s: %v", cfg, err)
		}
	}
	for _, cfg := range []string{`{}`, `{"token":""}`, `{"token":"x","max_history_days":0}`, `{"token":"x","lookback_days":-1}`,
		// A misspelt key would otherwise mean every channel.
		`{"token":"x","channel":["general"]}`} {
		if _, err := New(json.RawMessage(cfg), connector.Env{}); err == nil {
			t.Errorf("%s should be refused", cfg)
		}
	}
}

// A channel that turns private must not stay readable by everyone: every
// thread is read again with the new ACL, old ones outside the lookback
// window included. This was a bug in the Rust version.
func TestPrivacyChangeRereadsTheChannel(t *testing.T) {
	base := time.Now().Unix()
	day := int64(86400)
	sh := &shared{&world{
		TeamID: "T1", URL: "https://acme.slack.com/",
		Users: []fakeUser{
			{ID: "U1", Name: "ana", Email: "ana@acme.com", RealName: "Ana"},
			{ID: "U2", Name: "ben", Email: "ben@acme.com", RealName: "Ben"},
		},
		Channels: []fakeChannel{{ID: "C_X", Name: "deals", Member: true}},
		Messages: map[string][]fakeMsg{"C_X": {
			{TS: ts(base, -30*day), User: "U1", Text: "old pricing for Initech"},
			{TS: ts(base, -60), User: "U1", Text: "new pricing for Hooli"},
		}},
	}}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	if !canRead(s, "ben@acme.com", "initech") || !canRead(s, "ben@acme.com", "hooli") {
		t.Fatal("the public channel is readable by all members")
	}
	// A run with nothing changed reads only the window: the old thread is
	// not sent again.
	st, cur, _ := s.Run(t, c, "slack", cur)
	if st.Upserted+st.Unchanged != 1 || st.Deleted != 0 {
		t.Errorf("an incremental run reads only the window: %+v", st)
	}

	fake.mu.Lock()
	sh.w.Channels[0].Private = true
	sh.w.Channels[0].Members = []string{"U1"}
	fake.mu.Unlock()
	// The directory batch alone already takes the channel's threads away
	// from the workspace; its own batch reads them back for its members.
	b, err := c.NextBatch(context.Background(), cur)
	if err != nil || !b.More {
		t.Fatal(b.More, err)
	}
	if _, err := s.Apply("slack", b.Events); err != nil {
		t.Fatal(err)
	}
	for _, word := range []string{"initech", "hooli"} {
		if canRead(s, "ben@acme.com", word) {
			t.Errorf("ben reads %q between the directory batch and the channel's batch", word)
		}
	}
	st, cur, _ = s.Run(t, c, "slack", b.Cursor)
	if st.Upserted != 2 {
		t.Errorf("both threads are sent again with the new ACL: %+v", st)
	}
	for _, word := range []string{"initech", "hooli"} {
		if canRead(s, "ben@acme.com", word) {
			t.Errorf("ben still reads %q after the channel went private", word)
		}
		if !canRead(s, "ana@acme.com", word) {
			t.Errorf("ana, a member, cannot read %q", word)
		}
		if got := strings.Join(find(s, word).ACL, ","); got != "group:slack:C_X" {
			t.Errorf("%s ACL %q", word, got)
		}
	}

	// And back to public: the channel's member group is cleared.
	fake.mu.Lock()
	sh.w.Channels[0].Private = false
	fake.mu.Unlock()
	_, cur, _ = s.Run(t, c, "slack", cur)
	if !canRead(s, "ben@acme.com", "initech") {
		t.Error("public again: ben reads the old thread")
	}
	if _, ok := s.Groups["slack"]["group:slack:C_X"]; ok {
		t.Errorf("the old channel group is cleared: %v", s.Groups["slack"])
	}

	// Private again, with private channels turned off: the channel goes.
	fake.mu.Lock()
	sh.w.Channels[0].Private = true
	fake.mu.Unlock()
	off := fake.connector(t, map[string]any{"include_private": false})
	st, _, _ = s.Run(t, off, "slack", cur)
	if st.Deleted != 2 || s.Count() != 0 {
		t.Errorf("a channel that went private while private channels are off is removed: %+v, %d left", st, s.Count())
	}
}

func TestDeletesAndLeftChannels(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")

	// A deleted thread in the window is removed.
	fake.mu.Lock()
	sh.w.Messages["C_GEN"] = sh.w.Messages["C_GEN"][1:]
	fake.mu.Unlock()
	st, cur, _ := s.Run(t, c, "slack", cur)
	if st.Deleted != 1 || find(s, "expense policy") != nil {
		t.Errorf("deleted thread: %+v", st)
	}

	// The bot leaves #exec: its documents and member group go.
	fake.mu.Lock()
	sh.w.Channels[2].Member = false
	fake.mu.Unlock()
	st, cur, _ = s.Run(t, c, "slack", cur)
	if st.Deleted != 1 || find(s, "globex") != nil {
		t.Errorf("left channel: %+v", st)
	}
	if _, ok := s.Groups["slack"]["group:slack:G_EXEC"]; ok {
		t.Error("the left channel's group is cleared")
	}

	// Filtering to other channels drops #general too.
	only := fake.connector(t, map[string]any{"channels": []string{"#random"}})
	s.Run(t, only, "slack", cur)
	if s.Count() != 0 {
		t.Errorf("%d documents left", s.Count())
	}
}

// firstBatch runs a connector's first batch, the directory, and stops there,
// as a run that is interrupted does.
func firstBatch(t *testing.T, c *Connector, s *conformance.Sink, cur string) string {
	t.Helper()
	b, err := c.NextBatch(context.Background(), cur)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply("slack", b.Events); err != nil {
		t.Fatal(err)
	}
	return b.Cursor
}

// The bot is removed from a channel between the directory and that channel's
// batch: the run passes over it, and the next directory removes it and still
// brings the other channels' memberships and messages up to date.
func TestChannelLostMidRunDoesNotStopTheOthers(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	_, cur, _ := s.Run(t, c, "slack", "")
	cur = firstBatch(t, c, s, cur)
	fake.mu.Lock()
	sh.w.Channels[0].Member = false
	sh.w.Channels[2].Members = []string{"U1"}
	sh.w.Messages["G_EXEC"] = append(sh.w.Messages["G_EXEC"], fakeMsg{TS: ts(base, 5), User: "U1", Text: "signed the term sheet"})
	fake.mu.Unlock()

	_, cur, _ = s.Run(t, c, "slack", cur)
	if find(s, "expense policy") == nil || find(s, "term sheet") == nil {
		t.Error("a failed read removed #general, or kept #exec from being read")
	}
	s.Run(t, c, "slack", cur)
	if find(s, "expense policy") != nil {
		t.Error("the channel the bot was removed from is still indexed")
	}
	if canRead(s, "ben@acme.com", "globex") || !canRead(s, "ana@acme.com", "globex") {
		t.Error("#exec's membership was not updated")
	}
}

// A run taken up long after its directory reads the directory again first,
// so a channel made private meanwhile is never indexed as public, and reads
// only the channels it had left.
func TestResumedRunReadsAnOldDirectoryAgain(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	sh.w.Channels[1].Member = true
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	cur := firstBatch(t, c, s, "")
	cur = firstBatch(t, c, s, cur) // #general
	fake.mu.Lock()
	sh.w.Channels[1].Private, sh.w.Channels[1].Members = true, []string{"U1"}
	fake.mu.Unlock()
	c.now = func() time.Time { return time.Unix(base, 0).Add(time.Hour) }
	read := fake.count("conversations.history")
	s.Run(t, c, "slack", cur)
	if canRead(s, "ben@acme.com", "random chatter") || !canRead(s, "ana@acme.com", "random chatter") {
		t.Errorf("a channel made private mid-run: %+v", find(s, "random chatter"))
	}
	if got := fake.count("conversations.history") - read; got != 2 {
		t.Errorf("%d history calls after the new directory, want 2: #general was read already", got)
	}
}

func TestFetch(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	fake := newFake(t, sh.get)
	c := fake.connector(t, nil)
	s := conformance.NewSink()
	s.Run(t, c, "slack", "")
	for id, stored := range s.Docs["slack"] {
		d, err := c.Fetch(context.Background(), id)
		if err != nil {
			t.Fatalf("fetch %s: %v", id, err)
		}
		if d.Text != stored.Text || d.Title != stored.Title || d.URL != stored.URL || d.Author != stored.Author || strings.Join(d.ACL, ",") != strings.Join(stored.ACL, ",") {
			t.Errorf("fetch %s differs:\n%+v\n%+v", id, d, stored)
		}
	}
	gone := []string{"C_GEN/" + ts(base, -100), "C_GEN/1.000000", "C_NOPE/" + ts(base, -300), "C_RAND/" + ts(base, -90), "nonsense", "/x", "C_GEN/" + ts(base, -250)}
	fake.mu.Lock()
	sh.w.Channels[0].Private = true // private now, but on with include_private
	fake.mu.Unlock()
	d, err := c.Fetch(context.Background(), "C_GEN/"+ts(base, -300))
	if err != nil || strings.Join(d.ACL, ",") != "group:slack:C_GEN" {
		t.Errorf("fetch carries the channel's current ACL: %v %v", d.ACL, err)
	}
	// Repeated fetches read the workspace's people once, not each time.
	before := fake.count("users.list") + fake.count("auth.test")
	for range 3 {
		if _, err := c.Fetch(context.Background(), "C_GEN/"+ts(base, -300)); err != nil {
			t.Fatal(err)
		}
	}
	if got := fake.count("users.list") + fake.count("auth.test"); got != before {
		t.Errorf("fetches read the workspace again: %d calls, then %d", before, got)
	}
	// Once the copy is old, it is read again.
	c.now = func() time.Time { return time.Now().Add(workspaceTTL + time.Minute) }
	if _, err := c.Fetch(context.Background(), "C_GEN/"+ts(base, -300)); err != nil {
		t.Fatal(err)
	}
	if fake.count("auth.test") == 0 || fake.count("users.list")+fake.count("auth.test") == before {
		t.Error("an old copy of the workspace is read again")
	}
	off := fake.connector(t, map[string]any{"include_private": false})
	gone = append(gone, "C_GEN/"+ts(base, -300))
	for _, id := range gone {
		if _, err := off.Fetch(context.Background(), id); !errors.Is(err, connector.ErrGone) {
			t.Errorf("fetch %q: %v, want ErrGone", id, err)
		}
	}
}

// Apps post with an empty text and the content elsewhere; a message with
// nothing to read makes no document, and a preview of another channel's
// message is not this one's to show.
func TestAppMessages(t *testing.T) {
	base := time.Now().Unix()
	sh := &shared{baseWorld(base)}
	obj := func(k string, v any) map[string]any { return map[string]any{k: []any{v}} }
	sh.w.Messages["C_GEN"] = []fakeMsg{
		{TS: ts(base, -9), Extra: map[string]any{"username": "Pager", "attachments": []any{map[string]any{"title": "Checkout is down", "fallback": "x"}}}},
		{TS: ts(base, -8), User: "B1", Extra: obj("blocks", map[string]any{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": "Deploy of *api* finished"}})},
		{TS: ts(base, -7), User: "U1", Extra: obj("files", map[string]any{"id": "F1", "name": "q3-forecast.xlsx"})},
		{TS: ts(base, -6), User: "U1", Extra: obj("attachments", map[string]any{"is_msg_unfurl": true, "text": "from a private channel"})},
		{TS: ts(base, -5), User: "U1"},
	}
	c := newFake(t, sh.get).connector(t, nil)
	s := conformance.NewSink()
	s.Run(t, c, "slack", "")
	var got []string
	for id, d := range s.Docs["slack"] {
		if strings.HasPrefix(id, "C_GEN/") {
			got = append(got, d.Text)
		}
	}
	sort.Strings(got)
	want := []string{"Ana Ruiz: q3-forecast.xlsx", "Pager: Checkout is down", "bot: Deploy of *api* finished"}
	if !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestRender(t *testing.T) {
	names := map[string]string{"U1": "Ana"}
	for in, want := range map[string]string{
		"hi <@U1>, see <https://x.io|the doc>": "hi @Ana, see the doc (https://x.io)",
		"a < b":                                "a < b",
		"<@U9|someone> and <https://y.io>":     "@U9 and https://y.io",
		"R&amp;D &lt; 5k, <https://x.io/?a=1&amp;b=2>, typed &amp;lt;": "R&D < 5k, https://x.io/?a=1&b=2, typed &lt;",
	} {
		if got := render(in, names); got != want {
			t.Errorf("render(%q) = %q, want %q", in, got, want)
		}
	}
	if !tsLess("1700000009.999999", "1700000010.000002") || tsLess("1700000010.000002", "1700000009.999999") {
		t.Error("timestamps compare numerically")
	}
	if got := permalink("https://acme.slack.com/", "C1", "1700.0001"); got != "https://acme.slack.com/archives/C1/p17000001" {
		t.Errorf("permalink %q", got)
	}
}
