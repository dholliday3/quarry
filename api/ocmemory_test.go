package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/embed"
	"github.com/dholliday3/quarry/model"
)

func inTenSeconds() string { return time.Now().Add(10 * time.Second).UTC().Format(time.RFC3339) }

func recall(partition, text string) map[string]any {
	return map[string]any{"version": 1, "operation": "recall", "operationId": "mrq_1:knowledge", "partition": partition,
		"access": "read", "deadlineAt": inTenSeconds(), "input": map[string]any{"text": text}, "maxBytes": 8192}
}

func (en *env) memory(token string, body any) (int, map[string]any) {
	en.t.Helper()
	r := en.do("POST", "/oc/memory", token, nil, body)
	return r.status, r.json(en.t)
}

func TestMemoryRecallFollowsPartitionBindings(t *testing.T) {
	en := newEnv(t)
	status, body := en.memory(en.service, recall("ocmem_v1_abc", "payroll"))
	if status != 200 || !strings.Contains(body["text"].(string), "Onboarding checklist") || strings.Contains(body["text"].(string), "Restructuring") {
		t.Fatalf("unbound recall: %d %v", status, body)
	}
	if srcs := body["sources"].([]any); len(srcs) != 1 || srcs[0].(map[string]any)["id"] != en.public {
		t.Errorf("sources: %v", srcs)
	}

	en.must(en.do("PUT", "/v1/partitions/ocmem_v1_abc", en.admin, nil, map[string]any{"email": "cfo@acme.com"}), 200, nil)
	_, body = en.memory(en.service, recall("ocmem_v1_abc", "payroll"))
	if !strings.Contains(body["text"].(string), "Restructuring plan") {
		t.Errorf("bound recall: %v", body)
	}
	// The header is not consulted; the partition decides.
	r := en.do("POST", "/oc/memory", en.service, map[string]string{PrincipalHeader: "dev@acme.com"}, recall("ocmem_v1_abc", "restructuring"))
	if !strings.Contains(r.json(t)["text"].(string), "Restructuring plan") {
		t.Errorf("header changed the partition's person: %s", r.body)
	}
	// An admin token may call it too.
	if status, _ := en.memory(en.admin, recall("ocmem_v1_abc", "payroll")); status != 200 {
		t.Errorf("admin: %d", status)
	}

	// maxBytes cuts the text.
	small := recall("ocmem_v1_abc", "payroll")
	small["maxBytes"] = 40
	_, body = en.memory(en.service, small)
	if n := len(body["text"].(string)); n == 0 || n > 40 {
		t.Errorf("maxBytes 40 gave %d bytes", n)
	}
	huge := recall("ocmem_v1_abc", "payroll")
	huge["maxBytes"] = 1 << 20
	if status, _ := en.memory(en.service, huge); status != 200 {
		t.Errorf("huge maxBytes: %d", status)
	}
	// A long message is cut to the 4 KB search limit at a character
	// boundary rather than refused: words past it are not searched, and a
	// cut inside a character still searches.
	long := "abc " + strings.Repeat("éé ", 1000) + "payroll"
	status, body = en.memory(en.service, recall("ocmem_v1_abc", long))
	if status != 200 || strings.Contains(body["text"].(string), "Onboarding") {
		t.Errorf("a recall past the query limit: %d %v", status, body)
	}
	if status, body = en.memory(en.service, recall("ocmem_v1_abc", "payroll "+strings.Repeat("éé ", 2000))); status != 200 || !strings.Contains(body["text"].(string), "Onboarding") {
		t.Errorf("a long recall: %d %v", status, body)
	}
	// Empty input recalls nothing.
	_, body = en.memory(en.service, recall("ocmem_v1_abc", " "))
	if body["text"] != "" || len(body["sources"].([]any)) != 0 {
		t.Errorf("empty recall: %v", body)
	}
}

// The review's partition takeover cases.
func TestMemoryPartitionTakeover(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("PUT", "/v1/partitions/ocmem_v1_cfo", en.admin, nil, map[string]any{"email": "cfo@acme.com"}), 200, nil)

	// A user token cannot use partitions at all, so it can never act as
	// whoever one is bound to.
	r := en.do("POST", "/oc/memory", en.user, nil, recall("ocmem_v1_cfo", "restructuring"))
	if r.status != 403 || strings.Contains(string(r.body), "Restructuring") {
		t.Fatalf("user token on a partition: %d %s", r.status, r.body)
	}
	if r := en.do("POST", "/oc/memory", en.connector, nil, recall("ocmem_v1_cfo", "restructuring")); r.status != 403 {
		t.Errorf("connector token: %d", r.status)
	}
	// A user token cannot bind a partition either.
	if r := en.do("PUT", "/v1/partitions/ocmem_v1_mine", en.user, nil, map[string]any{"email": "cfo@acme.com"}); r.status != 403 {
		t.Errorf("user binding a partition: %d", r.status)
	}

	// Another tenant: its own document, its own tokens.
	ctx := context.Background()
	if err := en.e.Store.EnsureTenant(ctx, otherTenant, "Other"); err != nil {
		t.Fatal(err)
	}
	otherAdmin := en.token(otherTenant, model.Token{Kind: model.Admin})
	otherService := en.token(otherTenant, model.Token{Kind: model.Service})
	var src struct{ ID string }
	en.must(en.do("POST", "/v1/sources", otherAdmin, nil, map[string]any{"kind": "push", "name": "wiki"}), 201, &src)
	en.must(en.do("POST", "/v1/sources/"+src.ID+"/documents", otherAdmin, nil, map[string]any{"upsert": []any{
		map[string]any{"external_id": "m", "title": "Merger memo", "text": "Merger restructuring memo.", "acl": []string{"user:cfo@acme.com"}}}}), 200, nil)

	// The other tenant cannot read this tenant's binding: the same
	// partition there is unbound, so it searches as nobody.
	_, body := en.memory(otherService, recall("ocmem_v1_cfo", "restructuring"))
	if strings.Contains(body["text"].(string), "Merger memo") || strings.Contains(body["text"].(string), "Restructuring plan") {
		t.Errorf("another tenant used this tenant's binding: %v", body)
	}
	// Binding the same partition there changes nothing here.
	en.must(en.do("PUT", "/v1/partitions/ocmem_v1_cfo", otherAdmin, nil, map[string]any{"email": "dev@acme.com"}), 200, nil)
	_, body = en.memory(en.service, recall("ocmem_v1_cfo", "restructuring"))
	if !strings.Contains(body["text"].(string), "Restructuring plan") || strings.Contains(body["text"].(string), "Merger") {
		t.Errorf("binding in another tenant took over this one: %v", body)
	}
	_, body = en.memory(otherService, recall("ocmem_v1_cfo", "restructuring"))
	if strings.Contains(body["text"].(string), "Merger memo") {
		t.Errorf("the other tenant's binding is to dev: %v", body)
	}
	// Each tenant's search sees only its own documents.
	if got := en.titles(otherService, "cfo@acme.com", "restructuring"); has(got, "Restructuring plan") || !has(got, "Merger memo") {
		t.Errorf("other tenant search: %v", got)
	}
}

func TestMemoryTools(t *testing.T) {
	en := newEnv(t)
	en.must(en.do("PUT", "/v1/partitions/p1", en.admin, nil, map[string]any{"email": "cfo@acme.com"}), 200, nil)
	tool := func(name string, args any) (int, map[string]any) {
		return en.memory(en.service, map[string]any{"version": 1, "operation": "tool", "operationId": "t1", "partition": "p1",
			"access": "read", "deadlineAt": inTenSeconds(), "tool": name, "arguments": args})
	}
	status, body := tool("search", map[string]any{"query": "restructuring"})
	if status != 200 {
		t.Fatalf("search tool: %d %v", status, body)
	}
	results := body["result"].(map[string]any)["results"].([]any)
	if results[0].(map[string]any)["title"] != "Restructuring plan" {
		t.Errorf("search tool: %v", body)
	}
	status, body = tool("fetch", map[string]any{"id": en.secret})
	if status != 200 || !strings.Contains(body["result"].(map[string]any)["text"].(string), "Do not share") {
		t.Errorf("fetch tool: %d %v", status, body)
	}
	if _, ok := body["result"].(map[string]any)["acl"]; ok {
		t.Error("fetch tool returned the ACL")
	}
	status, body = tool("fetch", map[string]any{"id": "doc_nope"})
	if status != 400 || body["error"].(map[string]any)["code"] != "tool_failed" {
		t.Errorf("fetch of a missing doc: %d %v", status, body)
	}
	status, body = tool("remember", map[string]any{})
	if status != 400 || body["error"].(map[string]any)["code"] != "unknown_tool" {
		t.Errorf("unknown tool: %d %v", status, body)
	}
	status, _ = tool("search", map[string]any{"query": 7})
	if status != 400 {
		t.Errorf("bad arguments: %d", status)
	}

	// A long document is cut to fit OpenComputer's 64 KiB body limit.
	long := strings.Repeat("Quokka habitat survey results. ", 8000) // ~250 KB
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []any{doc("long", "Quokka survey", long)}}), 200, nil)
	r := en.do("POST", "/oc/memory", en.service, nil, map[string]any{"version": 1, "operation": "tool", "partition": "p1",
		"tool": "fetch", "arguments": map[string]any{"id": model.DocumentID(en.wiki, "long")}})
	if r.status != 200 || len(r.body) > 64<<10 {
		t.Errorf("long fetch: %d, %d bytes", r.status, len(r.body))
	}
	if !strings.HasPrefix(r.json(t)["result"].(map[string]any)["text"].(string), "Quokka habitat") {
		t.Errorf("long fetch text: %.100s", r.body)
	}
	// The rest is read from next_offset on.
	got, offset := "", 0.0
	for range 10 {
		_, body := en.memory(en.service, map[string]any{"version": 1, "operation": "tool", "partition": "p", "access": "read",
			"tool": "fetch", "arguments": map[string]any{"id": model.DocumentID(en.wiki, "long"), "offset": offset}})
		part := body["result"].(map[string]any)
		got += part["text"].(string)
		if part["next_offset"] == nil {
			break
		}
		offset = part["next_offset"].(float64)
	}
	if got != strings.TrimSpace(long) {
		t.Errorf("the parts of a long fetch make %d bytes, want %d", len(got), len(strings.TrimSpace(long)))
	}
}

// Text that takes more room as JSON is cut shorter, never to nothing, and
// its parts make up the whole.
func TestMemoryFetchOfTextWithEscapes(t *testing.T) {
	en := newEnv(t)
	for name, text := range map[string]string{
		"html":     strings.Repeat("<a href=\"x\">&amp;</a>\n", 12000),
		"code":     strings.Repeat("\tif a < b && c > d {\n\t\treturn \"\\\\\"\n\t}\n", 5000),
		"controls": "start " + strings.Repeat("\x01\x02\t\"", 40000) + " end",
		"japanese": strings.Repeat("返金は三十日以内です。\n", 30000),
		"plain":    strings.Repeat("Quokka habitat survey results. ", 100000),
	} {
		en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.connector, nil, map[string]any{"upsert": []any{doc(name, name, text)}}), 200, nil)
		whole := en.do("GET", "/v1/documents/"+model.DocumentID(en.wiki, name), en.service, nil, nil).json(t)["text"].(string)
		var got strings.Builder
		offset, parts := 0.0, 0
		for ; parts < 200; parts++ {
			r := en.do("POST", "/oc/memory", en.service, nil, map[string]any{"version": 1, "operation": "tool", "partition": "p",
				"tool": "fetch", "arguments": map[string]any{"id": model.DocumentID(en.wiki, name), "offset": offset, "limit": 200000}})
			if r.status != 200 || len(r.body) > 64<<10 {
				t.Fatalf("%s: %d, %d bytes", name, r.status, len(r.body))
			}
			part := r.json(t)["result"].(map[string]any)
			got.WriteString(part["text"].(string))
			if part["next_offset"] == nil {
				break
			}
			if next := part["next_offset"].(float64); next <= offset {
				t.Fatalf("%s: next_offset %v after %v", name, next, offset)
			} else {
				offset = next
			}
		}
		if got.String() != whole || len(whole) < 100000 {
			t.Errorf("%s: %d parts make %d bytes, want %d", name, parts, got.Len(), len(whole))
		}
	}
}

func TestMemoryRequestRules(t *testing.T) {
	en := newEnv(t)
	code := func(body map[string]any) (int, string) {
		status, b := en.memory(en.service, body)
		e, _ := b["error"].(map[string]any)
		c, _ := e["code"].(string)
		return status, c
	}
	late := recall("p", "payroll")
	late["deadlineAt"] = "2020-01-01T00:00:00Z"
	if s, c := code(late); s != 400 || c != "deadline_exceeded" {
		t.Errorf("past deadline: %d %s", s, c)
	}
	v2 := recall("p", "payroll")
	v2["version"] = 2
	if s, c := code(v2); s != 400 || c != "unsupported_version" {
		t.Errorf("version 2: %d %s", s, c)
	}
	op := recall("p", "payroll")
	op["operation"] = "store"
	if s, c := code(op); s != 400 || c != "unsupported_operation" {
		t.Errorf("operation: %d %s", s, c)
	}
	nop := recall("", "payroll")
	if s, c := code(nop); s != 400 || c != "invalid_request" {
		t.Errorf("no partition: %d %s", s, c)
	}
	bad := recall("p", "payroll")
	bad["deadlineAt"] = "tomorrow"
	if s, c := code(bad); s != 400 || c != "invalid_request" {
		t.Errorf("bad deadline: %d %s", s, c)
	}
}

// slowEmbedder takes its time over queries, minding the context.
type slowEmbedder struct {
	embed.Hash
	delay time.Duration
}

func (s slowEmbedder) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(s.delay):
	}
	return s.Hash.EmbedQuery(ctx, text)
}

func TestMemoryHonoursDeadline(t *testing.T) {
	en := newEnv(t)
	en.e.Embedder = slowEmbedder{Hash: en.e.Embedder.(embed.Hash), delay: 3 * time.Second}
	// A recall falls back to keywords while there is still time.
	body := recall("p", "payroll")
	body["deadlineAt"] = time.Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano)
	if status, b := en.memory(en.service, body); status != http.StatusOK || !strings.Contains(b["text"].(string), "payroll") {
		t.Errorf("recall beside a slow embedder: %d %v", status, b)
	}
	// A vector search has no fallback.
	body = recall("p", "")
	body["operation"], body["tool"] = "tool", "search"
	body["arguments"] = map[string]any{"query": "payroll", "mode": "vector"}
	body["deadlineAt"] = time.Now().Add(300 * time.Millisecond).UTC().Format(time.RFC3339Nano)
	start := time.Now()
	status, b := en.memory(en.service, body)
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the deadline was not honoured: took %v", took)
	}
	if status != http.StatusGatewayTimeout || b["error"].(map[string]any)["code"] != "deadline_exceeded" {
		t.Errorf("past the deadline: %d %v", status, b)
	}
}
