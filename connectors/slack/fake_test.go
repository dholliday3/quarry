package slack

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dholliday3/quarry/connector"
)

// A fake Slack Web API serving a world, for tests.

type fakeUser struct {
	ID, Name, Email, RealName string
	Bot, Restricted, Deleted  bool
}

type fakeChannel struct {
	ID, Name                  string
	Private, Member, Archived bool
	Members                   []string // user ids
}

type fakeMsg struct {
	TS, User, Text, ThreadTS, Subtype string
	// Edited is when the message was last edited, if it was.
	Edited  string
	Replies []fakeMsg
	// Extra fields of the message, such as blocks and attachments.
	Extra map[string]any
}

type world struct {
	TeamID, URL string
	Users       []fakeUser
	Channels    []fakeChannel
	Messages    map[string][]fakeMsg // channel id -> roots
}

type fakeSlack struct {
	mu    sync.Mutex
	world func() *world
	token string
	// rateLimitFirstHistory answers the first history call with a 429.
	rateLimitFirstHistory bool
	historyCalls          atomic.Int64
	// calls counts requests by method; guarded by mu.
	calls map[string]int
	// failHistory, when set, fails a history call with the Slack error it
	// returns, if not ""; "ratelimited" answers 429 every time.
	failHistory func(r *http.Request) string
	// emptyHistory, when set and ok, answers a history call with no
	// messages and next as its cursor to go on.
	emptyHistory func(r *http.Request) (next string, ok bool)
	// failReplies, when set, fails a replies call with the Slack error it
	// returns, if not "".
	failReplies func(r *http.Request) string
	srv         *httptest.Server
}

func newFake(t *testing.T, w func() *world) *fakeSlack {
	f := &fakeSlack{world: w, token: "xoxb-test", calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// connector builds a slack connector against the fake.
func (f *fakeSlack) connector(t *testing.T, config map[string]any) *Connector {
	t.Helper()
	cfg := map[string]any{"token": f.token, "api_base": f.srv.URL + "/api", "include_private": true}
	for k, v := range config {
		cfg[k] = v
	}
	raw, _ := json.Marshal(cfg)
	c, err := New(raw, connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	return c.(*Connector)
}

func reply(w http.ResponseWriter, v map[string]any) {
	if _, ok := v["ok"]; !ok {
		v["ok"] = true
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code string) { reply(w, map[string]any{"ok": false, "error": code}) }

// page serves items two at a time, so every client follows cursors.
func page[T any](items []T, cursor string) ([]T, string) {
	start, _ := strconv.Atoi(cursor)
	if start > len(items) {
		start = len(items)
	}
	end := min(start+2, len(items))
	next := ""
	if end < len(items) {
		next = strconv.Itoa(end)
	}
	return items[start:end], next
}

func msgJSON(m fakeMsg) map[string]any {
	v := map[string]any{"type": "message", "ts": m.TS, "user": m.User, "text": m.Text}
	if m.ThreadTS != "" {
		v["thread_ts"] = m.ThreadTS
	}
	if len(m.Replies) > 0 {
		v["thread_ts"] = m.TS
		v["reply_count"] = len(m.Replies)
		v["latest_reply"] = m.Replies[len(m.Replies)-1].TS
	}
	if m.Edited != "" {
		v["edited"] = map[string]any{"user": m.User, "ts": m.Edited}
	}
	if m.Subtype != "" {
		v["subtype"] = m.Subtype
	}
	maps.Copy(v, m.Extra)
	return v
}

func (f *fakeSlack) serve(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	token := r.FormValue("token")
	if h := r.Header.Get("Authorization"); h != "" {
		token = strings.TrimPrefix(h, "Bearer ")
	}
	if token != f.token {
		fail(w, "invalid_auth")
		return
	}
	method := strings.TrimPrefix(r.URL.Path, "/api/")
	if method == "conversations.history" && f.historyCalls.Add(1) == 1 && f.rateLimitFirstHistory {
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	if method == "conversations.history" && f.failHistory != nil {
		switch code := f.failHistory(r); code {
		case "":
		case "ratelimited":
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		default:
			fail(w, code)
			return
		}
	}
	if method == "conversations.history" && f.emptyHistory != nil {
		if next, ok := f.emptyHistory(r); ok {
			reply(w, map[string]any{"messages": []any{}, "has_more": next != "", "response_metadata": map[string]any{"next_cursor": next}})
			return
		}
	}
	if method == "conversations.replies" && f.failReplies != nil {
		if code := f.failReplies(r); code != "" {
			fail(w, code)
			return
		}
	}
	f.mu.Lock()
	wd := f.world()
	f.calls[method]++
	f.mu.Unlock()
	channel := func() *fakeChannel {
		for i := range wd.Channels {
			if wd.Channels[i].ID == r.FormValue("channel") {
				return &wd.Channels[i]
			}
		}
		return nil
	}
	cursor := r.FormValue("cursor")
	switch method {
	case "auth.test":
		reply(w, map[string]any{"url": wd.URL, "team_id": wd.TeamID, "team": "Acme"})
	case "users.list":
		users, next := page(wd.Users, cursor)
		var out []map[string]any
		for _, u := range users {
			out = append(out, map[string]any{
				"id": u.ID, "name": u.Name, "deleted": u.Deleted, "is_bot": u.Bot, "is_restricted": u.Restricted,
				"profile": map[string]any{"email": u.Email, "real_name": u.RealName},
			})
		}
		reply(w, map[string]any{"members": out, "response_metadata": map[string]any{"next_cursor": next}})
	case "conversations.list":
		types := r.FormValue("types")
		var list []fakeChannel
		for _, c := range wd.Channels {
			if c.Archived && r.FormValue("exclude_archived") == "true" {
				continue
			}
			if (c.Private && strings.Contains(types, "private_channel")) || (!c.Private && strings.Contains(types, "public_channel")) {
				list = append(list, c)
			}
		}
		chs, next := page(list, cursor)
		var out []map[string]any
		for _, c := range chs {
			out = append(out, map[string]any{"id": c.ID, "name": c.Name, "is_private": c.Private, "is_member": c.Member, "is_channel": true})
		}
		reply(w, map[string]any{"channels": out, "response_metadata": map[string]any{"next_cursor": next}})
	case "conversations.info":
		c := channel()
		if c == nil {
			fail(w, "channel_not_found")
			return
		}
		reply(w, map[string]any{"channel": map[string]any{"id": c.ID, "name": c.Name, "is_private": c.Private, "is_member": c.Member, "is_archived": c.Archived}})
	case "conversations.members":
		c := channel()
		if c == nil {
			fail(w, "channel_not_found")
			return
		}
		ids, next := page(c.Members, cursor)
		reply(w, map[string]any{"members": ids, "response_metadata": map[string]any{"next_cursor": next}})
	case "conversations.history":
		c := channel()
		if c == nil {
			fail(w, "channel_not_found")
			return
		}
		if !c.Member {
			fail(w, "not_in_channel")
			return
		}
		oldest, _ := strconv.ParseFloat(r.FormValue("oldest"), 64)
		latest := r.FormValue("latest")
		var msgs []fakeMsg
		for _, m := range wd.Messages[c.ID] {
			ts, _ := strconv.ParseFloat(m.TS, 64)
			if ts < oldest {
				continue
			}
			// latest is exclusive unless inclusive is set, as in Slack.
			if latest != "" && !tsLess(m.TS, latest) && (r.FormValue("inclusive") != "1" || tsLess(latest, m.TS)) {
				continue
			}
			msgs = append(msgs, m)
		}
		// Newest first, as Slack does.
		sort.Slice(msgs, func(i, j int) bool { return tsLess(msgs[j].TS, msgs[i].TS) })
		msgs, next := page(msgs, cursor)
		var out []map[string]any
		for _, m := range msgs {
			out = append(out, msgJSON(m))
		}
		reply(w, map[string]any{"messages": out, "has_more": next != "", "response_metadata": map[string]any{"next_cursor": next}})
	case "conversations.replies":
		c := channel()
		if c == nil {
			fail(w, "channel_not_found")
			return
		}
		if !c.Member {
			fail(w, "not_in_channel")
			return
		}
		for _, m := range wd.Messages[c.ID] {
			if m.TS != r.FormValue("ts") {
				continue
			}
			thread := []map[string]any{msgJSON(m)}
			for _, rep := range m.Replies {
				rep.ThreadTS = m.TS
				thread = append(thread, msgJSON(rep))
			}
			msgs, next := page(thread, cursor)
			reply(w, map[string]any{"messages": msgs, "has_more": next != "", "response_metadata": map[string]any{"next_cursor": next}})
			return
		}
		fail(w, "thread_not_found")
	default:
		fail(w, "unknown_method")
	}
}

// count returns how many requests a method has had.
func (f *fakeSlack) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}
