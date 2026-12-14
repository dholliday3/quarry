package github

import (
	"encoding/json"
	"fmt"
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

// A fake GitHub REST API serving a world, for tests. It serves under
// /api/v3/, as GitHub Enterprise Server does.

type fakeUser struct {
	Login, Email, Name string
}

type fakeComment struct {
	User, Body string
	Created    int64
}

type fakeIssue struct {
	Number           int
	Title, Body      string
	User             string
	PR, Merged       bool
	State            string
	Created, Updated int64
	Comments         []fakeComment
}

type fakeRepo struct {
	Name          string
	Visibility    string // public, private, internal
	Collaborators []string
	Issues        []fakeIssue
}

type world struct {
	Owner   string
	Org     bool
	Users   []fakeUser
	Members []string // org members' logins
	Repos   []fakeRepo
}

type fakeGitHub struct {
	world func() *world
	token string
	srv   *httptest.Server
	// rateLimitOnce answers the next issues listing with a primary rate
	// limit error.
	rateLimitOnce atomic.Bool
	// forbidCollaborators answers collaborator listings with 403.
	forbidCollaborators atomic.Bool
	mu                  sync.Mutex
	calls               map[string]int
}

func newFake(t *testing.T, w func() *world) *fakeGitHub {
	f := &fakeGitHub{world: w, token: "ghp_test", calls: map[string]int{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// connector builds a github connector against the fake.
func (f *fakeGitHub) connector(t *testing.T, config map[string]any) *Connector {
	t.Helper()
	cfg := map[string]any{"token": f.token, "owner": f.world().Owner, "api_url": f.srv.URL + "/"}
	for k, v := range config {
		cfg[k] = v
	}
	raw, _ := json.Marshal(cfg)
	c, err := New(raw, connector.Env{HTTP: f.srv.Client(), AllowCustomEndpoints: true})
	if err != nil {
		t.Fatal(err)
	}
	gc := c.(*Connector)
	gc.perPage = 2
	return gc
}

func (f *fakeGitHub) count(what string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[what]
}

func ts(unix int64) string { return time.Unix(unix, 0).UTC().Format(time.RFC3339) }

func (f *fakeGitHub) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
		return
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/api/v3/")
	if !ok || r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	wd := f.world()
	parts := strings.Split(path, "/")
	f.mu.Lock()
	f.calls[parts[0]+"/"+strconv.Itoa(len(parts))]++
	f.mu.Unlock()
	user := func(login string) map[string]any {
		return map[string]any{"login": login, "type": "User"}
	}
	switch {
	case len(parts) == 2 && parts[0] == "users":
		if strings.EqualFold(parts[1], wd.Owner) && wd.Org {
			typ := "User"
			if wd.Org {
				typ = "Organization"
			}
			writeJSON(w, map[string]any{"login": wd.Owner, "type": typ})
			return
		}
		for _, u := range wd.Users {
			if strings.EqualFold(u.Login, parts[1]) {
				v := map[string]any{"login": u.Login, "type": "User", "name": u.Name}
				if !wd.Org && strings.EqualFold(u.Login, wd.Owner) {
					v["login"] = wd.Owner
				}
				if u.Email != "" {
					v["email"] = u.Email
				}
				writeJSON(w, v)
				return
			}
		}
		sendNotFound(w)
	case len(parts) == 3 && parts[0] == "orgs" && parts[2] == "repos" && wd.Org:
		var out []any
		for _, rp := range wd.Repos {
			out = append(out, repoJSON(wd, rp))
		}
		f.page(w, r, out)
	case len(parts) == 2 && parts[0] == "user" && parts[1] == "repos" && !wd.Org:
		var out []any
		for _, rp := range wd.Repos {
			out = append(out, repoJSON(wd, rp))
		}
		f.page(w, r, out)
	case len(parts) == 3 && parts[0] == "orgs" && parts[2] == "members":
		var out []any
		for _, m := range wd.Members {
			out = append(out, user(m))
		}
		f.page(w, r, out)
	case len(parts) >= 3 && parts[0] == "repos" && strings.EqualFold(parts[1], wd.Owner):
		rp := findRepo(wd, parts[2])
		if rp == nil {
			sendNotFound(w)
			return
		}
		switch {
		case len(parts) == 3:
			writeJSON(w, repoJSON(wd, *rp))
		case len(parts) == 4 && parts[3] == "collaborators":
			if f.forbidCollaborators.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				writeJSON(w, map[string]any{"message": "Must have push access to view repository collaborators."})
				return
			}
			var out []any
			for _, c := range rp.Collaborators {
				out = append(out, user(c))
			}
			f.page(w, r, out)
		case len(parts) == 4 && parts[3] == "issues":
			if f.rateLimitOnce.CompareAndSwap(true, false) {
				w.Header().Set("X-RateLimit-Limit", "5000")
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(2*time.Second).Unix(), 10))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				writeJSON(w, map[string]any{"message": "API rate limit exceeded for user."})
				return
			}
			f.issues(w, r, wd, rp)
		case len(parts) == 5 && parts[3] == "issues":
			n, _ := strconv.Atoi(parts[4])
			for _, is := range rp.Issues {
				if is.Number == n {
					writeJSON(w, issueJSON(wd, rp, is))
					return
				}
			}
			sendNotFound(w)
		case len(parts) == 6 && parts[3] == "issues" && parts[5] == "comments":
			n, _ := strconv.Atoi(parts[4])
			for _, is := range rp.Issues {
				if is.Number == n {
					var out []any
					for _, c := range is.Comments {
						out = append(out, map[string]any{"body": c.Body, "user": user(c.User), "created_at": ts(c.Created)})
					}
					f.page(w, r, out)
					return
				}
			}
			sendNotFound(w)
		default:
			sendNotFound(w)
		}
	default:
		sendNotFound(w)
	}
}

func (f *fakeGitHub) issues(w http.ResponseWriter, r *http.Request, wd *world, rp *fakeRepo) {
	q := r.URL.Query()
	if q.Get("state") != "all" {
		http.Error(w, "the connector should list every state", http.StatusBadRequest)
		return
	}
	list := append([]fakeIssue(nil), rp.Issues...)
	if s := q.Get("since"); s != "" {
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			http.Error(w, "bad since", http.StatusBadRequest)
			return
		}
		kept := list[:0]
		for _, is := range list {
			if is.Updated >= t.Unix() {
				kept = append(kept, is)
			}
		}
		list = kept
	}
	sort.SliceStable(list, func(i, j int) bool {
		if q.Get("sort") == "updated" {
			if list[i].Updated != list[j].Updated {
				return list[i].Updated < list[j].Updated
			}
			return list[i].Number < list[j].Number
		}
		return list[i].Created < list[j].Created
	})
	out := make([]any, len(list))
	for i, is := range list {
		out[i] = issueJSON(wd, rp, is)
	}
	f.page(w, r, out)
}

func findRepo(wd *world, name string) *fakeRepo {
	for i := range wd.Repos {
		if strings.EqualFold(wd.Repos[i].Name, name) {
			return &wd.Repos[i]
		}
	}
	return nil
}

func repoJSON(wd *world, rp fakeRepo) map[string]any {
	return map[string]any{"name": rp.Name, "full_name": wd.Owner + "/" + rp.Name, "private": rp.Visibility != "public",
		"visibility": rp.Visibility, "owner": map[string]any{"login": wd.Owner}}
}

func issueJSON(wd *world, rp *fakeRepo, is fakeIssue) map[string]any {
	kind := "issues"
	if is.PR {
		kind = "pull"
	}
	v := map[string]any{
		"number": is.Number, "title": is.Title, "body": is.Body, "state": is.State,
		"user": map[string]any{"login": is.User}, "comments": len(is.Comments),
		"created_at": ts(is.Created), "updated_at": ts(is.Updated),
		"html_url": fmt.Sprintf("https://github.com/%s/%s/%s/%d", wd.Owner, rp.Name, kind, is.Number),
	}
	if is.PR {
		pr := map[string]any{"url": "x"}
		if is.Merged {
			pr["merged_at"] = ts(is.Updated)
		}
		v["pull_request"] = pr
	}
	return v
}

// page serves one page of out, with GitHub's Link header.
func (f *fakeGitHub) page(w http.ResponseWriter, r *http.Request, out []any) {
	per, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
	if per <= 0 {
		per = 30
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page <= 0 {
		page = 1
	}
	start := min((page-1)*per, len(out))
	end := min(start+per, len(out))
	if end < len(out) {
		u := *r.URL
		q := u.Query()
		q.Set("page", strconv.Itoa(page+1))
		u.RawQuery = q.Encode()
		w.Header().Set("Link", fmt.Sprintf(`<http://%s%s>; rel="next"`, r.Host, u.RequestURI()))
	}
	chunk := out[start:end]
	if chunk == nil {
		chunk = []any{}
	}
	writeJSON(w, chunk)
}

func writeJSON(w http.ResponseWriter, v any) {
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	_ = json.NewEncoder(w).Encode(v)
}

func sendNotFound(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]any{"message": "Not Found"})
}
