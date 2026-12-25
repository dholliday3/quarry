package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
)

// mcp posts one JSON-RPC message the way a streamable HTTP client does.
func (en *env) mcp(token, as string, msg any) response {
	en.t.Helper()
	h := map[string]string{"Accept": "application/json, text/event-stream"}
	if as != "" {
		h[PrincipalHeader] = as
	}
	return en.do("POST", "/mcp", token, h, msg)
}

func (en *env) call(token, as, tool string, args map[string]any) map[string]any {
	en.t.Helper()
	r := en.mcp(token, as, map[string]any{"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": args}})
	if r.status != 200 {
		en.t.Fatalf("tools/call %s: %d %s", tool, r.status, r.body)
	}
	res, ok := r.json(en.t)["result"].(map[string]any)
	if !ok {
		en.t.Fatalf("tools/call %s: %s", tool, r.body)
	}
	return res
}

func text(res map[string]any) string {
	var b strings.Builder
	for _, c := range res["content"].([]any) {
		b.WriteString(c.(map[string]any)["text"].(string))
	}
	return b.String()
}

func TestMCP(t *testing.T) {
	en := newEnv(t)
	r := en.mcp(en.service, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{
		"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "t", "version": "1"}}})
	if r.status != 200 || !strings.HasPrefix(r.header.Get("Content-Type"), "application/json") {
		t.Fatalf("initialize: %d %v %s", r.status, r.header, r.body)
	}
	init := r.json(t)["result"].(map[string]any)
	if init["protocolVersion"] != "2025-06-18" || init["serverInfo"].(map[string]any)["name"] != "quarry" || init["instructions"] == "" {
		t.Errorf("initialize: %v", init)
	}
	if r.header.Get("Mcp-Session-Id") != "" {
		t.Error("a stateless server sets no session")
	}
	if r := en.mcp(en.service, "", map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"}); r.status != http.StatusAccepted {
		t.Errorf("notification: %d %s", r.status, r.body)
	}

	r = en.mcp(en.service, "", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	var names []string
	for _, tool := range r.json(t)["result"].(map[string]any)["tools"].([]any) {
		names = append(names, tool.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "fetch,search" && strings.Join(names, ",") != "search,fetch" {
		t.Errorf("tools: %v", names)
	}
	// Only a wiki is connected, so nothing may tell the model of Slack.
	for _, kind := range []string{"slack", "drive"} {
		if strings.Contains(strings.ToLower(string(r.body)+init["instructions"].(string)), kind) {
			t.Errorf("the tools name %s, which is not connected", kind)
		}
	}

	// Search as the CFO finds the plan. The text is all there is: structured
	// content would send every passage twice.
	res := en.call(en.service, "cfo@acme.com", "search", map[string]any{"query": "restructuring"})
	if res["isError"] == true || !strings.Contains(text(res), "Restructuring plan") {
		t.Fatalf("search: %v", res)
	}
	if res["structuredContent"] != nil {
		t.Errorf("the results are sent twice: %v", res)
	}
	id := en.secret
	if first := strings.SplitN(text(res), "\n", 3)[1]; !strings.Contains(first, id) || !strings.Contains(first, "source: wiki (push)") {
		t.Errorf("first result: %s", first)
	}
	// As nobody, it is not there.
	res = en.call(en.service, "", "search", map[string]any{"query": "restructuring", "mode": "keyword", "limit": 5})
	if strings.Contains(text(res), "Restructuring plan") {
		t.Errorf("nobody sees the plan: %v", res)
	}
	// A user token searches as its own person.
	res = en.call(en.user, "", "search", map[string]any{"query": "restructuring"})
	if strings.Contains(text(res), "Restructuring plan") {
		t.Errorf("dev sees the plan: %v", res)
	}

	// Fetch for the CFO returns the text, never the ACL.
	res = en.call(en.service, "cfo@acme.com", "fetch", map[string]any{"id": id})
	if res["isError"] == true || !strings.Contains(text(res), "Do not share") {
		t.Fatalf("fetch: %v", res)
	}
	if res["structuredContent"] != nil || !strings.Contains(text(res), "source: wiki (push)") {
		t.Errorf("fetch: %v", res)
	}
	if strings.Contains(text(res), "group:wiki:execs") {
		t.Errorf("fetch leaks the ACL: %v", res)
	}
	// The same fetch for someone else is a tool error, not a leak.
	res = en.call(en.service, "", "fetch", map[string]any{"id": id})
	if res["isError"] != true || strings.Contains(text(res), "Do not share") {
		t.Errorf("denied fetch: %v", res)
	}
	// Bad arguments are tool errors too.
	res = en.call(en.service, "", "search", map[string]any{"query": "x", "mode": "psychic"})
	if res["isError"] != true {
		t.Errorf("bad mode: %v", res)
	}

	r = en.mcp(en.service, "", map[string]any{"jsonrpc": "2.0", "id": 7, "method": "nope"})
	if r.status == 200 {
		if e, ok := r.json(t)["error"].(map[string]any); !ok || e["code"] != float64(-32601) {
			t.Errorf("unknown method: %s", r.body)
		}
	} else if r.status != http.StatusBadRequest {
		// The SDK refuses an unknown method before dispatch.
		t.Errorf("unknown method: %d %s", r.status, r.body)
	}
	if r := en.do("GET", "/mcp", en.service, map[string]string{"Accept": "text/event-stream"}, nil); r.status != http.StatusMethodNotAllowed {
		t.Errorf("GET /mcp: %d", r.status)
	}
}

// A long document comes in parts that add up to the whole, over MCP, REST and
// the memory API.
func TestLongDocumentsComeInParts(t *testing.T) {
	en := newEnv(t)
	var b strings.Builder
	for i := range 6000 {
		fmt.Fprintf(&b, "Zeile %d über Rückerstattung 返金ポリシー.\n", i)
	}
	whole := strings.TrimSpace(b.String())
	en.must(en.do("POST", "/v1/sources/"+en.wiki+"/documents", en.admin, nil, map[string]any{
		"upsert": []map[string]any{{"external_id": "long", "title": "Long", "text": whole, "acl": []string{"public"}}}}), 200, nil)
	id := model.DocumentID(en.wiki, "long")

	next := regexp.MustCompile(`\n\n\[(\d+) more bytes\. To read on, fetch (\S+) with offset (\d+)\.\]$`)
	var got strings.Builder
	args := map[string]any{"id": id}
	for parts := 1; ; parts++ {
		res := en.call(en.service, "", "fetch", args)
		part := text(res)
		if res["isError"] == true || len(part) > fetchPart+500 || parts > 12 {
			t.Fatalf("part %d: %d bytes, %.200s", parts, len(part), part)
		}
		_, body, _ := strings.Cut(part, "\n\n")
		m := next.FindStringSubmatch(part)
		if m == nil {
			got.WriteString(body)
			break
		}
		if m[2] != id {
			t.Fatalf("told to fetch %s", m[2])
		}
		got.WriteString(strings.TrimSuffix(body, m[0]))
		args = map[string]any{"id": id, "offset": json.Number(m[3])}
	}
	if got.String() != whole {
		t.Errorf("the parts make %d bytes, want %d", got.Len(), len(whole))
	}

	get := func(query string, status int) (d map[string]any) {
		en.must(en.do("GET", "/v1/documents/"+id+query, en.service, nil, nil), status, &d)
		return d
	}
	if d := get("", 200); d["text"] != whole || d["size"] != float64(len(whole)) || d["next_offset"] != nil || d["source"] != "wiki" || d["source_kind"] != "push" {
		t.Errorf("without a limit the whole text comes: %v %v %v", d["size"], d["next_offset"], d["source"])
	}
	var rest strings.Builder
	for offset := 0.0; ; {
		d := get(fmt.Sprintf("?offset=%.0f&limit=70001", offset), 200)
		rest.WriteString(d["text"].(string))
		if d["next_offset"] == nil {
			break
		}
		offset = d["next_offset"].(float64)
	}
	if rest.String() != whole {
		t.Error("the parts read over REST do not make the whole")
	}
	for _, bad := range []string{"?offset=-1", "?limit=0", "?limit=x", fmt.Sprintf("?offset=%d", len(whole))} {
		get(bad, 400)
	}
	if res := en.call(en.service, "", "fetch", map[string]any{"id": id, "offset": len(whole) + 5}); res["isError"] != true || !strings.Contains(text(res), "past the end") {
		t.Errorf("an offset past the end: %v", res)
	}
}

func TestCutKeepsCharactersWhole(t *testing.T) {
	const whole = "ab 返金 c"
	for limit := 1; limit <= len(whole)+1; limit++ {
		var got strings.Builder
		for offset := 0; ; {
			v := documentView{Text: whole, Size: len(whole)}
			v.cut(offset, limit)
			if !utf8.ValidString(v.Text) || v.Text == "" {
				t.Fatalf("limit %d, offset %d: %q", limit, offset, v.Text)
			}
			got.WriteString(v.Text)
			if v.NextOffset == 0 {
				break
			}
			offset = v.NextOffset
		}
		if got.String() != whole {
			t.Errorf("limit %d: %q", limit, got.String())
		}
	}
}

func TestSearchTextTellsWeakMatches(t *testing.T) {
	long := strings.Repeat("word ", 400)
	weak := engine.Result{Title: "Handbook", DocumentID: "doc_1", Source: "Handbook", SourceKind: "google_drive", Weak: true,
		MissingWords: []string{"zebra"}, Passages: []engine.Passage{{Text: long}, {Text: "second"}}}
	good := engine.Result{Title: "Zebras", DocumentID: "doc_2", SourceID: "src_1", Passages: []engine.Passage{{Text: long}, {Text: "second"}}}
	got := searchText([]engine.Result{weak})
	if !strings.HasPrefix(got, "No good match.") || !strings.Contains(got, "source: Handbook (google_drive) | weak match, lacks: zebra") ||
		len(got) > 700 || strings.Contains(got, "second") {
		t.Errorf("only a weak match:\n%s", got)
	}
	got = searchText([]engine.Result{good, weak})
	if strings.Contains(got, "No good match") || !strings.Contains(got, strings.TrimSpace(long)) || !strings.Contains(got, "second") {
		t.Errorf("a good match and a weak one:\n%s", got)
	}
}
