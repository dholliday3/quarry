package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/secrets"
	"github.com/dholliday3/quarry/store"
)

// versionOf is a stored document's version.
func (en *env) versionOf(id string) string {
	en.t.Helper()
	st, err := en.e.Store.DocStates(context.Background(), []string{id})
	if err != nil {
		en.t.Fatal(err)
	}
	s, ok := st[id]
	if !ok {
		en.t.Fatalf("document %s is not stored", id)
	}
	return model.Version(s.VersionHash, s.ACL)
}

// lookupRaw looks uris up and returns each entry as raw JSON.
func (en *env) lookupRaw(token, as string, uris ...string) []json.RawMessage {
	en.t.Helper()
	var h map[string]string
	if as != "" {
		h = map[string]string{PrincipalHeader: as}
	}
	var out struct {
		Documents []json.RawMessage `json:"documents"`
	}
	en.must(en.do("POST", "/v1/lookup", token, h, map[string]any{"uris": uris}), http.StatusOK, &out)
	if len(out.Documents) != len(uris) {
		en.t.Fatalf("%d entries for %d uris", len(out.Documents), len(uris))
	}
	return out.Documents
}

type lookedUp struct {
	URI       string   `json:"uri"`
	Found     bool     `json:"found"`
	ACL       []string `json:"acl"`
	Version   string   `json:"version"`
	UpdatedAt *int64   `json:"updated_at"`
}

func (en *env) lookup(token, as string, uris ...string) []lookedUp {
	en.t.Helper()
	var out []lookedUp
	for _, raw := range en.lookupRaw(token, as, uris...) {
		var l lookedUp
		if err := json.Unmarshal(raw, &l); err != nil {
			en.t.Fatal(err)
		}
		out = append(out, l)
	}
	return out
}

func TestLookup(t *testing.T) {
	en := newEnv(t)
	onboardingURL := "https://wiki.example/onboarding"
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{
		"groups": []map[string]any{{"group": "group:wiki:execs", "members": []string{"hana@acme.com"}}},
		"upsert": []map[string]any{{"external_id": "dated", "title": "Dated", "text": "dated", "url": "https://wiki.example/dated",
			"updated_at": 1765000000, "acl": []string{"public"}}},
	}), http.StatusOK, nil)

	// Each uri answered in order and echoed, by url or by id.
	uris := []string{en.secret, onboardingURL, "https://wiki.example/missing", en.public, "https://wiki.example/dated"}
	got := en.lookup(en.service, "Hana@Acme.com", uris...)
	for i, l := range got {
		if l.URI != uris[i] {
			t.Errorf("entry %d is for %q, want %q", i, l.URI, uris[i])
		}
	}
	if !got[0].Found || !slices.Equal(got[0].ACL, []string{"user:cfo@acme.com", "group:wiki:execs"}) || got[0].Version != en.versionOf(en.secret) {
		t.Errorf("the restricted document as a member: %+v", got[0])
	}
	if got[0].UpdatedAt != nil {
		t.Errorf("a document with no update time has updated_at %d", *got[0].UpdatedAt)
	}
	if !got[1].Found || got[1].Version != en.versionOf(en.public) || !slices.Equal(got[1].ACL, []string{"public"}) {
		t.Errorf("by url: %+v", got[1])
	}
	if got[2].Found || !got[3].Found || got[3].Version != got[1].Version {
		t.Errorf("missing, then by id: %+v %+v", got[2], got[3])
	}
	if got[4].UpdatedAt == nil || *got[4].UpdatedAt != 1765000000 {
		t.Errorf("updated_at: %+v", got[4])
	}

	// Not readable and not indexed look the same, byte for byte but for
	// the uri.
	raw := en.lookupRaw(en.service, "bob@acme.com", en.secret, "doc_000000000000000000000000")
	notFound := func(uri string) string { return `{"uri":"` + uri + `","found":false}` }
	if string(raw[0]) != notFound(en.secret) || string(raw[1]) != notFound("doc_000000000000000000000000") {
		t.Errorf("not readable %s, not indexed %s", raw[0], raw[1])
	}

	// Who asks: nobody sees public documents only, a service or admin
	// token the person it names.
	for _, c := range []struct {
		token, as string
		secret    bool
	}{{en.service, "", false}, {en.admin, "", false}, {en.admin, "cfo@acme.com", true}, {en.service, "cfo@acme.com", true}} {
		got := en.lookup(c.token, c.as, en.secret, en.public)
		if got[0].Found != c.secret || !got[1].Found {
			t.Errorf("as %q: %+v", c.as, got)
		}
	}

	// Several documents with one url: the first by id the person may read.
	var other struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "mirror"}), http.StatusCreated, &other)
	en.must(en.do("POST", "/v1/sources/"+other.ID+"/documents", en.admin, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "copy", "title": "Onboarding (copy)", "text": "A copy.", "url": onboardingURL, "acl": []string{"user:cfo@acme.com"}}}}), http.StatusOK, nil)
	mirror := model.DocumentID(other.ID, "copy")
	first := min(mirror, en.public)
	if got := en.lookup(en.service, "cfo@acme.com", onboardingURL); got[0].Version != en.versionOf(first) {
		t.Errorf("the cfo, who reads both, got %+v; want %s's version", got[0], first)
	}
	if got := en.lookup(en.service, "bob@acme.com", onboardingURL); got[0].Version != en.versionOf(en.public) {
		t.Errorf("bob, who reads only the wiki's, got %+v", got[0])
	}

	// A token's source scope: outside it, not found.
	scoped := en.token(testenv.Tenant, model.Token{Kind: model.Service, Sources: []string{other.ID}})
	got = en.lookup(scoped, "cfo@acme.com", en.public, mirror, onboardingURL)
	if got[0].Found || !got[1].Found || got[2].Version != en.versionOf(mirror) {
		t.Errorf("scoped to the mirror: %+v", got)
	}

	// Limits.
	many := make([]string, 101)
	for i := range many {
		many[i] = "u"
	}
	long := strings.Repeat("x", 64<<10)
	for name, body := range map[string]any{
		"no uris":       map[string]any{"uris": []string{}},
		"no body":       nil,
		"101 uris":      map[string]any{"uris": many},
		"unknown field": map[string]any{"uris": []string{"a"}, "limit": 3},
		"not strings":   map[string]any{"uris": []int{1}},
	} {
		if r := en.do("POST", "/v1/lookup", en.service, nil, body); r.status != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, r.status, r.body)
		}
	}
	longs := make([]string, 100)
	for i := range longs {
		longs[i] = long[:len(long)-3] + fmt.Sprintf("%03d", i)
	}
	if got := en.lookup(en.service, "", longs...); len(got) != 100 || got[99].URI != longs[99] {
		t.Errorf("100 uris of 64 KiB: %d entries", len(got))
	}
	// A document's url can be longer than a search query: one of 10 KB is
	// found.
	longURL := "https://wiki.example/" + strings.Repeat("y", 10<<10)
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "long", "title": "Long", "text": "a long url", "url": longURL, "acl": []string{"public"}}}}), http.StatusOK, nil)
	if got := en.lookup(en.service, "", longURL); len(got) != 1 || !got[0].Found {
		t.Errorf("a 10 KB url: %d entries, found %v", len(got), len(got) == 1 && got[0].Found)
	}
	// An empty or overlong uri is not found, in its place; the rest are
	// answered.
	got = en.lookup(en.service, "", en.public, "", long+"x", "")
	if len(got) != 4 || !got[0].Found || got[1].Found || got[1].URI != "" || got[2].Found || got[2].URI != long+"x" || got[3].Found {
		t.Errorf("with empty and overlong uris: %+v", got)
	}
	if got := en.lookup(en.service, "", ""); len(got) != 1 || got[0].Found {
		t.Errorf("an empty uri alone: %+v", got)
	}
	// It answers with ACLs, which readers are never shown: user and
	// connector tokens may not ask.
	for _, tok := range []string{en.user, en.connector} {
		r := en.do("POST", "/v1/lookup", tok, nil, map[string]any{"uris": []string{en.public}})
		if r.status != http.StatusForbidden || r.json(t)["error"].(map[string]any)["code"] != "forbidden" {
			t.Errorf("%d %s", r.status, r.body)
		}
	}
}

type changeList struct {
	Changes []struct {
		URI       string  `json:"uri"`
		Version   *string `json:"version"`
		Removed   bool    `json:"removed"`
		UpdatedAt *int64  `json:"updated_at"`
	} `json:"changes"`
	Cursor string `json:"cursor"`
	More   bool   `json:"more"`
}

func (en *env) changes(token, cursor string, limit int) changeList {
	en.t.Helper()
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out changeList
	en.must(en.do("GET", "/v1/changes?"+q.Encode(), token, nil, nil), http.StatusOK, &out)
	if out.Cursor == "" {
		en.t.Fatal("an empty cursor")
	}
	for _, c := range out.Changes {
		if c.UpdatedAt == nil || *c.UpdatedAt <= 0 || c.URI == "" || (c.Removed == (c.Version != nil)) {
			en.t.Fatalf("a malformed change: %+v", c)
		}
	}
	return out
}

// changesAtLeast is changes, waiting until there are n: on Postgres a
// change shows once every older write on the server has ended, and other
// tests may be writing.
func (en *env) changesAtLeast(token, cursor string, n int) changeList {
	en.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		p := en.changes(token, cursor, 0)
		if len(p.Changes) >= n || time.Now().After(deadline) {
			return p
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// changesUntil is changes, waiting until they are want (as describe
// writes them), as changesAtLeast does.
func (en *env) changesUntil(token, cursor string, want ...string) changeList {
	en.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		p := en.changes(token, cursor, 0)
		if slices.Equal(p.describe(), want) || time.Now().After(deadline) {
			return p
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// describe is each change as "uri version" or "uri removed".
func (l changeList) describe() []string {
	out := []string{}
	for _, c := range l.Changes {
		if c.Removed {
			out = append(out, c.URI+" removed")
		} else {
			out = append(out, c.URI+" "+*c.Version)
		}
	}
	return out
}

func TestChanges(t *testing.T) {
	en := newEnv(t)
	push := func(body map[string]any) {
		t.Helper()
		en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, body), http.StatusOK, nil)
	}
	onboarding := "https://wiki.example/onboarding"
	seeded := []string{onboarding + " " + en.versionOf(en.public), en.secret + " " + en.versionOf(en.secret)}
	slices.Sort(seeded)

	// Everything so far, in pages of one.
	en.changesAtLeast(en.admin, "", 2)
	p1 := en.changes(en.admin, "", 1)
	p2 := en.changes(en.admin, p1.Cursor, 1)
	if !p1.More || p2.More || len(p1.Changes) != 1 || len(p2.Changes) != 1 {
		t.Fatalf("pages of one: %+v %+v", p1, p2)
	}
	got := append(p1.describe(), p2.describe()...)
	slices.Sort(got) // one push wrote both
	if !slices.Equal(got, seeded) {
		t.Errorf("seeded changes %v, want %v", got, seeded)
	}
	if all := en.changes(en.service, "", 0); len(all.Changes) != 2 || all.More || all.Cursor != p2.Cursor {
		t.Errorf("in one page: %+v (cursor %s, want %s)", all, all.Cursor, p2.Cursor)
	}
	// Nothing new: the same cursor back, so polling works.
	cur := p2.Cursor
	if p := en.changes(en.admin, cur, 0); len(p.Changes) != 0 || p.More || p.Cursor != cur {
		t.Errorf("nothing new: %+v", p)
	}

	// The same document again changes nothing; a new ACL alone does.
	push(map[string]any{"upsert": []map[string]any{{"external_id": "onboarding", "title": "Onboarding checklist",
		"text": "Laptop setup, payroll forms and the onboarding buddy program.", "url": onboarding, "acl": []string{"public"}}}})
	if p := en.changes(en.admin, cur, 0); len(p.Changes) != 0 {
		t.Errorf("an unchanged push: %v", p.describe())
	}
	before := en.versionOf(en.public)
	push(map[string]any{"upsert": []map[string]any{{"external_id": "onboarding", "title": "Onboarding checklist",
		"text": "Laptop setup, payroll forms and the onboarding buddy program.", "url": onboarding, "acl": []string{"domain:acme.com"}}}})
	p := en.changesAtLeast(en.admin, cur, 1)
	if after := en.versionOf(en.public); after == before || !slices.Equal(p.describe(), []string{onboarding + " " + after}) {
		t.Errorf("an ACL change: %v (version was %s)", p.describe(), before)
	}
	cur = p.Cursor

	// Deletes and retains are removals, with no version.
	push(map[string]any{"delete": []string{"layoffs"}})
	push(map[string]any{"upsert": []map[string]any{{"external_id": "temp", "title": "Temp", "text": "temporary", "acl": []string{"public"}}}})
	push(map[string]any{"retain": []string{"onboarding"}})
	temp := model.DocumentID(en.wiki, "temp")
	// One page answers each uri once, from the document now: temp's insert
	// and removal are one entry.
	p = en.changesUntil(en.admin, cur, en.secret+" removed", temp+" removed")
	if d := p.describe(); !slices.Equal(d, []string{en.secret + " removed", temp + " removed"}) {
		t.Errorf("a delete, an insert and a retain: %v", d)
	}
	cur = p.Cursor

	// A scoped token sees only its sources' changes, and its cursor moves
	// past the others'.
	var other struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "other"}), http.StatusCreated, &other)
	scoped := en.token(testenv.Tenant, model.Token{Kind: model.Service, Sources: []string{other.ID}})
	start := en.changes(scoped, "", 0)
	if len(start.Changes) != 0 {
		t.Errorf("scoped to an empty source: %v", start.describe())
	}
	push(map[string]any{"upsert": []map[string]any{{"external_id": "more", "title": "More", "text": "more", "acl": []string{"public"}}}})
	en.changesAtLeast(en.admin, cur, 1) // shown, so the scoped read below steps past it
	afterWiki := en.changes(scoped, start.Cursor, 0)
	if len(afterWiki.Changes) != 0 {
		t.Errorf("scoped token saw %v", afterWiki.describe())
	}
	en.must(en.do("POST", "/v1/sources/"+other.ID+"/documents", en.admin, nil, map[string]any{"upsert": []map[string]any{
		{"external_id": "x", "title": "X", "text": "x", "acl": []string{"public"}}}}), http.StatusOK, nil)
	if p := en.changesAtLeast(scoped, afterWiki.Cursor, 1); !slices.Equal(p.describe(), []string{model.DocumentID(other.ID, "x") + " " + en.versionOf(model.DocumentID(other.ID, "x"))}) {
		t.Errorf("scoped token's next change: %v", p.describe())
	}
	// temp's removal may show again first: on Postgres its insert's entry
	// can be read, answered as removed, before the removal's entry shows
	// (an older write elsewhere on the server held it back).
	others := func(p changeList) []string {
		return slices.DeleteFunc(p.describe(), func(d string) bool { return d == temp+" removed" })
	}
	p = en.changes(en.admin, cur, 0)
	for deadline := time.Now().Add(15 * time.Second); len(others(p)) < 2 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		p = en.changes(en.admin, cur, 0)
	}
	if len(others(p)) != 2 {
		t.Errorf("the admin sees both sources: %v", p.describe())
	}

	// X-Quarry-Principal is not read.
	if r := en.do("GET", "/v1/changes", en.service, map[string]string{PrincipalHeader: "not an email"}, nil); r.status != http.StatusOK {
		t.Errorf("with a principal that is not an email: %d %s", r.status, r.body)
	}
	// Bad requests, and tokens that may not read the log.
	for _, q := range []string{"limit=0", "limit=501", "limit=x", "limit=-1", "cursor=nope", "cursor=c1.1", "cursor=c1.-1.2", "cursor=c1.01.2",
		"cursor=c2.1.2", "cursor=c2.XYZ.1.2", "cursor=c2.ab.1.-2"} {
		if r := en.do("GET", "/v1/changes?"+q, en.admin, nil, nil); r.status != http.StatusBadRequest {
			t.Errorf("%s: %d %s", q, r.status, r.body)
		}
	}
	// Cursors the log can no longer read on from: an older build's, and
	// another log's.
	logID := strings.Split(cur, ".")[1]
	otherLog := "0123456789abcdef"
	if logID == otherLog {
		otherLog = "fedcba9876543210"
	}
	for _, c := range []string{"c1.5.6", strings.Replace(cur, logID, otherLog, 1)} {
		r := en.do("GET", "/v1/changes?cursor="+url.QueryEscape(c), en.admin, nil, nil)
		if r.status != http.StatusGone || r.json(t)["error"].(map[string]any)["code"] != "cursor_expired" {
			t.Errorf("%s: %d %s", c, r.status, r.body)
		}
	}
	if p := en.changes(en.admin, "", 500); len(p.Changes) == 0 {
		t.Error("limit=500 is allowed")
	}
	for _, tok := range []string{en.user, en.connector} {
		r := en.do("GET", "/v1/changes", tok, nil, nil)
		if r.status != http.StatusForbidden || r.json(t)["error"].(map[string]any)["code"] != "forbidden" {
			t.Errorf("%d %s", r.status, r.body)
		}
	}
}

func TestMyACL(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{
		"groups": []map[string]any{{"group": "group:wiki:execs", "members": []string{"hana@acme.com"}}}}), http.StatusOK, nil)
	tokens := func(token, as string) []string {
		t.Helper()
		var h map[string]string
		if as != "" {
			h = map[string]string{PrincipalHeader: as}
		}
		var out struct{ Tokens []string }
		en.must(en.do("GET", "/v1/me/acl", token, h, nil), http.StatusOK, &out)
		return out.Tokens
	}
	hana := []string{"domain:acme.com", "group:wiki:execs", "public", "user:hana@acme.com"}
	for _, c := range []struct {
		token, as string
		want      []string
	}{
		{en.service, "", []string{"public"}},
		{en.admin, "", []string{"public"}},
		{en.service, "Hana@Acme.com", hana},
		{en.admin, "hana@acme.com", hana},
		{en.user, "", []string{"domain:acme.com", "public", "user:dev@acme.com"}},
		{en.user, "dev@acme.com", []string{"domain:acme.com", "public", "user:dev@acme.com"}},
	} {
		if got := tokens(c.token, c.as); !slices.Equal(got, c.want) {
			t.Errorf("as %q: %v, want %v", c.as, got, c.want)
		}
	}
	// A token limited to some sources sees the person's groups that a
	// document in them is shared with, whichever source set the members:
	// here an identity source outside its scope.
	var other, idp struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "other"}), http.StatusCreated, &other)
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "idp"}), http.StatusCreated, &idp)
	en.must(en.do("POST", "/v1/sources/"+idp.ID+"/documents", en.admin, nil, map[string]any{
		"groups": []map[string]any{{"group": "group:idp:board", "members": []string{"hana@acme.com"}}}}), http.StatusOK, nil)
	en.must(en.do("POST", "/v1/sources/"+other.ID+"/documents", en.admin, nil, map[string]any{
		"groups": []map[string]any{{"group": "group:other:unshared", "members": []string{"hana@acme.com"}}},
		"upsert": []map[string]any{{"external_id": "minutes", "title": "Minutes", "text": "board minutes", "acl": []string{"group:idp:board"}}}}),
		http.StatusOK, nil)
	scoped := en.token(testenv.Tenant, model.Token{Kind: model.Service, Sources: []string{other.ID}})
	if got, want := tokens(scoped, "hana@acme.com"), []string{"domain:acme.com", "group:idp:board", "public", "user:hana@acme.com"}; !slices.Equal(got, want) {
		t.Errorf("scoped to the other source: %v, want %v", got, want)
	}
	if got := tokens(en.service, "hana@acme.com"); !slices.Contains(got, "group:wiki:execs") || !slices.Contains(got, "group:idp:board") ||
		!slices.Contains(got, "group:other:unshared") {
		t.Errorf("unscoped: %v", got)
	}
	if got := tokens(scoped, ""); !slices.Equal(got, []string{"public"}) {
		t.Errorf("scoped, as nobody: %v", got)
	}
	if r := en.do("GET", "/v1/me/acl", en.user, map[string]string{PrincipalHeader: "hana@acme.com"}, nil); r.status != http.StatusForbidden {
		t.Errorf("a user token naming another person: %d", r.status)
	}
	if r := en.do("GET", "/v1/me/acl", en.connector, nil, nil); r.status != http.StatusForbidden {
		t.Errorf("connector: %d", r.status)
	}
}

// The server deletes change log entries past changes.keep_days when it
// starts, and hourly after.
func TestChangeLogIsPruned(t *testing.T) {
	en := newEnv(t)
	st, ok := en.e.Store.(*store.Store)
	if !ok {
		t.Skip("needs Postgres")
	}
	if p := en.changesAtLeast(en.admin, "", 2); len(p.Changes) != 2 {
		t.Fatalf("before: %v", p.describe())
	}
	if _, err := st.Pool.Exec(context.Background(), `UPDATE document_changes SET changed_at = changed_at - 3 * 86400`); err != nil {
		t.Fatal(err)
	}
	h := New(Deps{Engine: en.e, Runner: en.runner, Secrets: mustSecrets(t, en), Tenant: testenv.Tenant, ChangesKeepDays: 2})
	defer h.Close()
	deadline := time.Now().Add(10 * time.Second)
	for len(en.changes(en.admin, "", 0).Changes) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("entries past keep_days were not pruned")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func mustSecrets(t *testing.T, en *env) *secrets.Secrets {
	t.Helper()
	sec, err := secrets.New(en.e.Store, testKey)
	if err != nil {
		t.Fatal(err)
	}
	return sec
}
