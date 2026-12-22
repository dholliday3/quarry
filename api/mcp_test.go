package api

import (
	"net/http"
	"strings"
	"testing"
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

	// Search as the CFO finds the plan, with text and structured content.
	res := en.call(en.service, "cfo@acme.com", "search", map[string]any{"query": "restructuring"})
	if res["isError"] == true || !strings.Contains(text(res), "Restructuring plan") {
		t.Fatalf("search: %v", res)
	}
	results := res["structuredContent"].(map[string]any)["results"].([]any)
	id := results[0].(map[string]any)["id"].(string)
	if id != en.secret {
		t.Errorf("first result %s", id)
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
	sc := res["structuredContent"].(map[string]any)
	if !strings.Contains(sc["text"].(string), "Do not share") {
		t.Errorf("structured fetch: %v", sc)
	}
	if strings.Contains(text(res), "group:wiki:execs") || sc["acl"] != nil {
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
