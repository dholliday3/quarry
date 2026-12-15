package intercom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
)

// A fake Intercom REST API serving a world, for tests.

type fakeAdmin struct {
	ID          int
	Name, Email string
}

type fakeTeam struct {
	ID     int
	Name   string
	Admins []int
}

type fakePart struct {
	Type, Body string
	Created    int64
	Author     string // admin name, or "" for the customer
}

type fakeConv struct {
	ID               string
	Created, Updated int64
	Subject, Body    string
	Customer         string
	AdminID, TeamID  int
	State            string
	Parts            []fakePart
	// Gone is listed by search but not found when read, as a conversation
	// deleted between the two.
	Gone bool
}

type fakeArticle struct {
	ID          string
	Title, Body string
	State       string
	Author      int
	Updated     int64
	// Unlisted leaves the article out of listings, as a listing that
	// shifted while it was paged would.
	Unlisted bool
}

type world struct {
	App      string
	Admins   []fakeAdmin
	Teams    []fakeTeam
	Convs    []fakeConv
	Articles []fakeArticle
}

type fakeIntercom struct {
	world func() *world
	token string
	srv   *httptest.Server
	// rateLimitOnce answers the next search with 429.
	rateLimitOnce atomic.Bool
	// onSearch runs before a search is answered.
	onSearch func(body map[string]any)
	// failSearch, when set, answers a search with the status it returns,
	// if not 0.
	failSearch func(body map[string]any) int
	mu         sync.Mutex
	calls      map[string]int
}

func newFake(t *testing.T, w func() *world) *fakeIntercom {
	f := &fakeIntercom{world: w, token: "tok", calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeIntercom) connector(t *testing.T, config map[string]any) *Connector {
	t.Helper()
	cfg := map[string]any{"token": f.token, "api_url": f.srv.URL + "/"}
	for k, v := range config {
		cfg[k] = v
	}
	raw, _ := json.Marshal(cfg)
	c, err := New(raw, connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	ic := c.(*Connector)
	ic.perPage = 2
	ic.sleep = func(context.Context, time.Duration) error { return nil }
	return ic
}

func (f *fakeIntercom) count(what string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[what]
}

func (f *fakeIntercom) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		send(w, http.StatusUnauthorized, map[string]any{"type": "error.list"})
		return
	}
	if r.Header.Get("Intercom-Version") == "" {
		http.Error(w, "the connector should send Intercom-Version", http.StatusBadRequest)
		return
	}
	wd := f.world()
	path := strings.Trim(r.URL.Path, "/")
	parts := strings.Split(path, "/")
	f.mu.Lock()
	f.calls[r.Method+" "+parts[0]+"/"+strconv.Itoa(len(parts))]++
	f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && path == "me":
		send(w, 200, map[string]any{"type": "admin", "id": "1", "app": map[string]any{"type": "app", "id_code": wd.App}})
	case r.Method == http.MethodGet && path == "admins":
		var out []any
		for _, a := range wd.Admins {
			out = append(out, map[string]any{"type": "admin", "id": strconv.Itoa(a.ID), "name": a.Name, "email": a.Email})
		}
		send(w, 200, map[string]any{"type": "admin.list", "admins": out})
	case r.Method == http.MethodGet && path == "teams":
		var out []any
		for _, t := range wd.Teams {
			out = append(out, map[string]any{"type": "team", "id": strconv.Itoa(t.ID), "name": t.Name, "admin_ids": t.Admins})
		}
		send(w, 200, map[string]any{"type": "team.list", "teams": out})
	case r.Method == http.MethodPost && path == "conversations/search":
		f.search(w, r)
	case r.Method == http.MethodGet && len(parts) == 2 && parts[0] == "conversations":
		if r.URL.Query().Get("display_as") != "plaintext" {
			http.Error(w, "the connector should ask for plain text", http.StatusBadRequest)
			return
		}
		for _, c := range wd.Convs {
			if c.ID == parts[1] && !c.Gone {
				send(w, 200, convJSON(wd, c, true))
				return
			}
		}
		send(w, 404, map[string]any{"type": "error.list"})
	case r.Method == http.MethodGet && path == "articles":
		per, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if per <= 0 || page <= 0 {
			http.Error(w, "page and per_page", http.StatusBadRequest)
			return
		}
		var listed []fakeArticle
		for _, a := range wd.Articles {
			if !a.Unlisted {
				listed = append(listed, a)
			}
		}
		total := (len(listed) + per - 1) / per
		var out []any
		for i := (page - 1) * per; i < min(page*per, len(listed)); i++ {
			out = append(out, articleJSON(listed[i]))
		}
		send(w, 200, map[string]any{"type": "list", "data": out, "pages": map[string]any{"page": page, "per_page": per, "total_pages": total}})
	case r.Method == http.MethodGet && len(parts) == 2 && parts[0] == "articles":
		for _, a := range wd.Articles {
			if a.ID == parts[1] {
				send(w, 200, articleJSON(a))
				return
			}
		}
		send(w, 404, map[string]any{"type": "error.list"})
	default:
		send(w, 404, map[string]any{"type": "error.list"})
	}
}

func (f *fakeIntercom) search(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	json.NewDecoder(r.Body).Decode(&body)
	if f.onSearch != nil {
		f.onSearch(body)
	}
	if f.failSearch != nil {
		if code := f.failSearch(body); code != 0 {
			send(w, code, map[string]any{"type": "error.list"})
			return
		}
	}
	if f.rateLimitOnce.CompareAndSwap(true, false) {
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(time.Second).Unix(), 10))
		send(w, http.StatusTooManyRequests, map[string]any{"type": "error.list"})
		return
	}
	wd := f.world()
	q, _ := body["query"].(map[string]any)
	field, _ := q["field"].(string)
	op, _ := q["operator"].(string)
	val, _ := q["value"].(float64)
	if (field != "updated_at" && field != "created_at") || op != ">" {
		http.Error(w, "unexpected query", http.StatusBadRequest)
		return
	}
	srt, _ := body["sort"].(map[string]any)
	sortField, _ := srt["field"].(string)
	if srt["order"] != "ascending" {
		http.Error(w, "unexpected sort", http.StatusBadRequest)
		return
	}
	pg, _ := body["pagination"].(map[string]any)
	per := 20
	if p, ok := pg["per_page"].(float64); ok {
		per = int(p)
	}
	start := 0
	if s, ok := pg["starting_after"].(string); ok {
		start, _ = strconv.Atoi(strings.TrimPrefix(s, "cur"))
	}
	key := func(c fakeConv, f string) int64 {
		if f == "created_at" {
			return c.Created
		}
		return c.Updated
	}
	var list []fakeConv
	for _, c := range wd.Convs {
		if key(c, field) > int64(val) {
			list = append(list, c)
		}
	}
	sort.SliceStable(list, func(i, j int) bool { return key(list[i], sortField) < key(list[j], sortField) })
	var out []any
	end := min(start+per, len(list))
	for _, c := range list[min(start, len(list)):end] {
		out = append(out, convJSON(wd, c, false))
	}
	pages := map[string]any{"type": "pages", "per_page": per}
	if end < len(list) {
		pages["next"] = map[string]any{"starting_after": "cur" + strconv.Itoa(end)}
	}
	send(w, 200, map[string]any{"type": "conversation.list", "conversations": out, "total_count": len(list), "pages": pages})
}

func convJSON(wd *world, c fakeConv, full bool) map[string]any {
	admin := func(id int) map[string]any {
		for _, a := range wd.Admins {
			if a.ID == id {
				return map[string]any{"type": "admin", "id": strconv.Itoa(a.ID), "name": a.Name, "email": a.Email}
			}
		}
		return map[string]any{"type": "admin", "id": strconv.Itoa(id)}
	}
	customer := map[string]any{"type": "user", "id": "u1", "name": c.Customer, "email": strings.ToLower(c.Customer) + "@customer.example"}
	v := map[string]any{
		"type": "conversation", "id": c.ID, "created_at": c.Created, "updated_at": c.Updated, "state": c.State,
		"title": nil, "admin_assignee_id": c.AdminID, "team_assignee_id": c.TeamID,
		"source": map[string]any{"subject": c.Subject, "body": c.Body, "author": customer},
	}
	if full {
		var parts []any
		for _, p := range c.Parts {
			a := customer
			for _, ad := range wd.Admins {
				if ad.Name == p.Author {
					a = admin(ad.ID)
				}
			}
			parts = append(parts, map[string]any{"type": "conversation_part", "part_type": p.Type, "body": p.Body, "created_at": p.Created, "author": a})
		}
		v["conversation_parts"] = map[string]any{"type": "conversation_part.list", "conversation_parts": parts, "total_count": len(parts)}
	}
	return v
}

func articleJSON(a fakeArticle) map[string]any {
	return map[string]any{"type": "article", "id": a.ID, "title": a.Title, "body": a.Body, "state": a.State,
		"author_id": a.Author, "updated_at": a.Updated, "url": "https://help.example/articles/" + a.ID}
}

func send(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
