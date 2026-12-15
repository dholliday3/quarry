package api

import (
	"context"
	"encoding/base64"
	"net/http"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testenv"
	"github.com/dholliday3/quarry/model"
)

func doc(id, title, text string) map[string]any {
	return map[string]any{"external_id": id, "title": title, "text": text, "acl": []string{"public"}}
}

func TestPushOnlyToPushSourcesByItsConnector(t *testing.T) {
	en := newEnv(t)
	var fakeSrc, other struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "fake", "name": "fake"}), 201, &fakeSrc)
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "other"}), 201, &other)
	body := map[string]any{"upsert": []any{doc("x", "Zebra notes", "zebra")}}

	// A pulled source accepts no pushes, even from an admin.
	if r := en.do("POST", "/v1/sources/"+fakeSrc.ID+"/documents", en.admin, nil, body); r.status != 400 {
		t.Errorf("push to a fake source: %d %s", r.status, r.body)
	}
	// A connector token writes only to its own source.
	if r := en.do("POST", "/v1/sources/"+other.ID+"/documents", en.connector, nil, body); r.status != 403 {
		t.Errorf("connector token on another source: %d", r.status)
	}
	if r := en.do("POST", "/v1/sources/src_nope/documents", en.connector, nil, body); r.status != 403 {
		t.Errorf("connector token on a missing source: %d", r.status)
	}
	// Service and user tokens cannot push at all.
	for _, tok := range []string{en.service, en.user} {
		if r := en.do("POST", "/v1/sources/"+en.wiki+"/documents", tok, nil, body); r.status != 403 {
			t.Errorf("push by a reader: %d", r.status)
		}
	}
	// A connector token for another tenant's source cannot reach this one.
	ctx := context.Background()
	if err := en.e.Store.EnsureTenant(ctx, otherTenant, "Other"); err != nil {
		t.Fatal(err)
	}
	foreign, err := en.e.Store.CreateSource(ctx, model.Source{TenantID: otherTenant, Kind: "push", Name: "wiki"})
	if err != nil {
		t.Fatal(err)
	}
	if r := en.do("POST", "/v1/sources/"+foreign.ID+"/documents", en.admin, nil, body); r.status != 404 {
		t.Errorf("admin pushing to another tenant's source: %d", r.status)
	}
	// The right connector token works, and records the push.
	var stats map[string]int
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, body), 200, &stats)
	if stats["upserted"] != 1 {
		t.Errorf("stats: %v", stats)
	}
	src, _ := en.e.Store.GetSource(ctx, testenv.Tenant, en.wiki)
	if src.LastSyncAt == nil || src.Syncing {
		t.Errorf("push not recorded or lease kept: %+v", src)
	}
	if got := en.titles(en.service, "", "zebra"); !has(got, "Zebra notes") {
		t.Errorf("pushed doc: %v", got)
	}
}

func TestPushEventOrder(t *testing.T) {
	en := newEnv(t)
	push := func(body any) map[string]int {
		t.Helper()
		var stats map[string]int
		en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, body), 200, &stats)
		return stats
	}
	// Upsert then delete: gone. Delete then upsert: there.
	push(map[string]any{"events": []any{
		map[string]any{"type": "upsert", "document": doc("a", "Aardvark facts", "aardvark")},
		map[string]any{"type": "delete", "external_id": "a"},
		map[string]any{"type": "delete", "external_id": "b"},
		map[string]any{"type": "upsert", "document": doc("b", "Badger facts", "badger")},
	}})
	if got := en.titles(en.service, "", "aardvark"); has(got, "Aardvark facts") {
		t.Errorf("upsert then delete left the document: %v", got)
	}
	if got := en.titles(en.service, "", "badger"); !has(got, "Badger facts") {
		t.Errorf("delete then upsert lost the document: %v", got)
	}
	// Retain then upsert keeps the new document; the old ones go.
	stats := push(map[string]any{"events": []any{
		map[string]any{"type": "retain", "keep": []string{"b"}},
		map[string]any{"type": "upsert", "document": doc("c", "Cheetah facts", "cheetah")},
	}})
	if stats["deleted"] != 2 {
		t.Errorf("retain deleted %d, want the two seeded documents", stats["deleted"])
	}
	if got := en.titles(en.service, "", "cheetah"); !has(got, "Cheetah facts") {
		t.Errorf("upsert after retain: %v", got)
	}
	// A group that comes before the document it opens, and a person.
	stats = push(map[string]any{"events": []any{
		map[string]any{"type": "person", "email": "Eve@acme.com", "name": "Eve"},
		map[string]any{"type": "group", "group": "group:wiki:ops", "members": []string{"EVE@acme.com"}},
		map[string]any{"type": "upsert", "document": map[string]any{"external_id": "d", "title": "Dingo runbook", "text": "dingo", "acl": []string{"group:wiki:ops"}}},
		map[string]any{"type": "retain_range", "from": "c", "to": "d", "keep": []string{}},
	}})
	if stats["people"] != 1 || stats["groups"] != 1 || stats["deleted"] != 1 {
		t.Errorf("stats: %v", stats)
	}
	if got := en.titles(en.service, "eve@acme.com", "dingo"); !has(got, "Dingo runbook") {
		t.Errorf("group member: %v", got)
	}
	if got := en.titles(en.service, "", "dingo"); has(got, "Dingo runbook") {
		t.Errorf("nobody sees the runbook: %v", got)
	}
	if got := en.titles(en.service, "", "cheetah"); has(got, "Cheetah facts") {
		t.Errorf("retain_range kept c: %v", got)
	}

	// An ACL change alone: the document's text stays, its readers change;
	// an id not stored is passed over.
	stats = push(map[string]any{"events": []any{
		map[string]any{"type": "acl", "external_id": "d", "acl": []string{"user:Fay@acme.com"}},
		map[string]any{"type": "acl", "external_id": "nope", "acl": []string{"public"}},
	}})
	if stats["upserted"] != 1 {
		t.Errorf("acl change stats: %v", stats)
	}
	if got := en.titles(en.service, "eve@acme.com", "dingo"); has(got, "Dingo runbook") {
		t.Errorf("eve still reads the runbook after its acl changed: %v", got)
	}
	if got := en.titles(en.service, "fay@acme.com", "dingo"); !has(got, "Dingo runbook") {
		t.Errorf("fay cannot read the runbook: %v", got)
	}

	// A file, base64 in JSON.
	file := map[string]any{"name": "notes.md", "content_base64": base64.StdEncoding.EncodeToString([]byte("# Emu\n\nEmus cannot fly."))}
	push(map[string]any{"upsert": []any{map[string]any{"external_id": "e", "title": "Emu notes", "file": file, "acl": []string{"public"}}}})
	var d map[string]any
	en.must(en.do("GET", "/v1/documents/"+model.DocumentID(en.wiki, "e"), en.service, nil, nil), 200, &d)
	if d["text"] != "# Emu\n\nEmus cannot fly." {
		t.Errorf("file text: %q", d["text"])
	}

	// Bad bodies are refused before anything is applied.
	for _, bad := range []any{
		map[string]any{"events": []any{map[string]any{"type": "upsert", "document": doc("f", "Fox", "fox")}}, "delete": []string{"b"}},
		map[string]any{"events": []any{map[string]any{"type": "explode"}}},
		map[string]any{"events": []any{map[string]any{"type": "upsert", "document": doc("", "No id", "x")}}},
		map[string]any{"events": []any{map[string]any{"type": "group", "group": "wiki:ops"}}},
		map[string]any{"events": []any{map[string]any{"type": "retain"}}},
		map[string]any{"events": []any{map[string]any{"type": "delete"}}},
		map[string]any{"events": []any{map[string]any{"type": "acl", "external_id": "b"}}},
		map[string]any{"events": []any{map[string]any{"type": "acl", "acl": []string{"public"}}}},
		map[string]any{"upserts": []any{doc("f", "Fox", "fox")}},
		map[string]any{"upsert": []any{map[string]any{"external_id": "f", "file": map[string]any{"name": "a.md", "content_base64": "%%%"}}}},
		map[string]any{"groups": []any{map[string]any{"group": "ops", "members": []string{}}}},
	} {
		if r := en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, bad); r.status != 400 {
			t.Errorf("bad push %v: %d %s", bad, r.status, r.body)
		}
	}
	if got := en.titles(en.service, "", "badger"); !has(got, "Badger facts") {
		t.Errorf("a refused push changed something: %v", got)
	}
}

func TestPushWaitsForAnotherWriter(t *testing.T) {
	en := newEnv(t)
	ctx := context.Background()
	f, _, err := en.e.Store.BeginSync(ctx, en.wiki, "other", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan response)
	go func() {
		done <- en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []any{doc("g", "Gecko", "gecko")}})
	}()
	time.Sleep(300 * time.Millisecond)
	select {
	case r := <-done:
		t.Fatalf("push did not wait: %d %s", r.status, r.body)
	default:
	}
	if err := en.e.Store.EndSync(ctx, f, nil); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.status != http.StatusOK {
		t.Fatalf("push after the lease: %d %s", r.status, r.body)
	}
}

func TestConnectorTokenCannotGrantAccessToAnotherSource(t *testing.T) {
	en := newEnv(t)
	var hr struct{ ID string }
	en.must(en.do("POST", "/v1/sources", en.admin, nil, map[string]any{"kind": "push", "name": "hr"}), 201, &hr)
	secret := doc("pay", "Salary bands", "walrus salaries")
	secret["acl"] = []string{"group:hr:all"}
	en.must(en.do("POST", "/v1/sources/"+hr.ID+"/documents", en.admin, nil, map[string]any{"upsert": []any{secret}}), 200, nil)

	for _, group := range []string{"group:hr:all", "group:wikis:all", "group:wiki"} {
		for form, body := range map[string]any{
			"keyed":  map[string]any{"upsert": []any{doc("w", "Walrus page", "walrus")}, "groups": []any{map[string]any{"group": group, "members": []string{"eve@acme.com"}}}},
			"events": map[string]any{"events": []any{map[string]any{"type": "group", "group": group, "members": []string{"eve@acme.com"}}}},
		} {
			if r := en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, body); r.status != 403 {
				t.Errorf("%s %s: %d %s", group, form, r.status, r.body)
			}
		}
	}
	if got := en.titles(en.service, "eve@acme.com", "walrus"); has(got, "Salary bands") || has(got, "Walrus page") {
		t.Errorf("a refused push was applied: eve finds %v", got)
	}
	// Even an admin's push may only set groups its source owns; the hr
	// source owns group:hr:, and an admin can grant others in config.
	if r := en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.admin, nil, map[string]any{"groups": []any{map[string]any{"group": "group:hr:all", "members": []string{"eve@acme.com"}}}}); r.status != 403 {
		t.Errorf("admin push into another source's namespace: %d %s", r.status, r.body)
	}
	en.must(en.do("POST", "/v1/sources/"+hr.ID+"/documents", en.admin, nil, map[string]any{"groups": []any{map[string]any{"group": "group:hr:all", "members": []string{"eve@acme.com"}}}}), 200, nil)
	if got := en.titles(en.service, "eve@acme.com", "walrus"); !has(got, "Salary bands") {
		t.Errorf("after an admin added her, eve finds %v", got)
	}
}

func TestUnknownFieldsAreRefusedNotIgnored(t *testing.T) {
	en := newEnv(t)
	for _, c := range []struct {
		method, path string
		body         map[string]any
	}{
		{"POST", "/v1/search", map[string]any{"query": "x", "updated_after": 1765000000}},
		{"PUT", "/v1/principals/ann@acme.com", map[string]any{"name": "Ann", "groups": []string{"group:wiki:execs"}}},
	} {
		if r := en.do(c.method, c.path, en.admin, nil, c.body); r.status != 400 {
			t.Errorf("%s %s: %d %s", c.method, c.path, r.status, r.body)
		}
	}
}
