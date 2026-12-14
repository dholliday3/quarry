package main_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/internal/testdb"
)

// TestEndToEnd runs the real binary the way an agent platform uses it:
// an admin adds a folder and a push source, a service token searches as
// different people over REST, MCP and OpenComputer's memory API, and the
// data survives a restart.
func TestEndToEnd(t *testing.T) {
	dbURL := testdb.URL(t)
	bin := filepath.Join(t.TempDir(), "quarry")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	endToEnd(t, bin, dbURL)
}

// TestEndToEndSQLite runs the same journey on the small tier: the server
// on one SQLite file, which must still hold everything after a restart.
func TestEndToEndSQLite(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "quarry")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	path := filepath.Join(t.TempDir(), "quarry.db")
	// Only serve creates the file: the CLI refuses one that is missing,
	// most often a relative path read from another directory.
	tok := exec.Command(bin, "token", "create", "-kind", "service")
	tok.Env = append(os.Environ(), "QUARRY_DATABASE_URL=sqlite://"+path)
	if out, err := tok.CombinedOutput(); err == nil || !strings.Contains(string(out), "no SQLite database at "+path) {
		t.Fatalf("token create on a missing file: %v\n%s", err, out)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("token create made the file: %v", err)
	}
	s := endToEnd(t, bin, "sqlite://"+path)
	status := s.call("GET", "/v1/status", admin, "", nil, 200)
	if name, _ := status["index"].(map[string]any)["name"].(string); !strings.HasPrefix(name, "sqlite") {
		t.Fatalf("search index %q, want the SQLite file", name)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the database file: %v", err)
	}
}

const admin = "qry_e2e_admin_token_0123456789abcdef"

type server struct {
	t    *testing.T
	base string
	cmd  *exec.Cmd
}

func start(t *testing.T, bin, dbURL, root string) *server {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	cmd := exec.Command(bin, "serve")
	cmd.Env = append(os.Environ(), "QUARRY_DATABASE_URL="+dbURL, "QUARRY_ADDR="+addr, "QUARRY_ADMIN_TOKEN="+admin,
		"QUARRY_FILES_ROOT="+root, "QUARRY_SYNC_INTERVAL_SECS=3600", "QUARRY_HASH_DIMS=64",
		"QUARRY_MASTER_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	var logs bytes.Buffer
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{t: t, base: "http://" + addr, cmd: cmd}
	t.Cleanup(func() {
		s.stop()
		if t.Failed() {
			t.Logf("server log:\n%s", logs.String())
		}
	})
	for i := 0; i < 100; i++ {
		if resp, err := http.Get(s.base + "/healthz"); err == nil {
			resp.Body.Close()
			return s
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("server did not start:\n%s", logs.String())
	return nil
}

func (s *server) stop() {
	if s.cmd.Process != nil && s.cmd.ProcessState == nil {
		s.cmd.Process.Signal(os.Interrupt)
		s.cmd.Wait()
	}
}

func (s *server) call(method, path, token, person string, body any, want int) map[string]any {
	s.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, s.base+path, r)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if person != "" {
		req.Header.Set("X-Quarry-Principal", person)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		s.t.Fatalf("%s %s: status %d, want %d: %s", method, path, resp.StatusCode, want, data)
	}
	out := map[string]any{}
	json.Unmarshal(data, &out)
	return out
}

func titlesOf(res map[string]any) string {
	var t []string
	list, _ := res["results"].([]any)
	for _, r := range list {
		t = append(t, r.(map[string]any)["title"].(string))
	}
	return strings.Join(t, ",")
}

func endToEnd(t *testing.T, bin, dbURL string) *server {
	root := t.TempDir()
	os.MkdirAll(filepath.Join(root, "handbook"), 0o755)
	os.WriteFile(filepath.Join(root, "handbook", "expenses.md"), []byte("# Expenses\n\nSubmit receipts for travel within thirty days."), 0o644)
	s := start(t, bin, dbURL, root)

	folder := s.call("POST", "/v1/sources", admin, "", map[string]any{"kind": "files", "name": "handbook",
		"config": map[string]any{"path": filepath.Join(root, "handbook")}}, 201)
	push := s.call("POST", "/v1/sources", admin, "", map[string]any{"kind": "push", "name": "wiki"}, 201)
	s.call("POST", "/v1/sources/"+folder["id"].(string)+"/sync", admin, "", nil, 202)
	s.call("POST", "/v1/sources/"+push["id"].(string)+"/documents", admin, "", map[string]any{"events": []any{
		map[string]any{"type": "group", "group": "group:wiki:finance", "members": []string{"gina@acme.com"}},
		map[string]any{"type": "upsert", "document": map[string]any{"external_id": "budget", "title": "Travel budget",
			"text": "The travel budget for next year is frozen.", "acl": []string{"group:wiki:finance"}}},
	}}, 200)
	svc := s.call("POST", "/v1/tokens", admin, "", map[string]any{"kind": "service", "label": "e2e"}, 201)["token"].(string)

	waitFor := func(person, want string) {
		t.Helper()
		var got string
		for i := 0; i < 100; i++ {
			got = titlesOf(s.call("POST", "/v1/search", svc, person, map[string]any{"query": "travel", "mode": "keyword"}, 200))
			if got == want {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("search as %q: got %q, want %q", person, got, want)
	}
	waitFor("bob@acme.com", "Expenses")
	waitFor("gina@acme.com", "Travel budget,Expenses")

	// MCP: the same rules through an agent's tool call.
	s.call("POST", "/mcp", svc, "bob@acme.com", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "e2e", "version": "1"}}}, 200)
	res := s.call("POST", "/mcp", svc, "bob@acme.com", map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{"name": "search", "arguments": map[string]any{"query": "travel budget"}}}, 200)
	if b, _ := json.Marshal(res); strings.Contains(string(b), "frozen") {
		t.Fatalf("bob saw the finance document over MCP: %s", b)
	}

	// OpenComputer memory: a partition bound to Gina recalls her documents.
	s.call("PUT", "/v1/partitions/acme-gina", admin, "", map[string]any{"email": "gina@acme.com"}, 200)
	mem := s.call("POST", "/oc/memory", svc, "", map[string]any{"version": 1, "operation": "recall", "operationId": "op1",
		"partition": "acme-gina", "input": map[string]any{"text": "travel budget"}}, 200)
	if text, _ := mem["text"].(string); !strings.Contains(text, "frozen") {
		t.Fatalf("recall for gina: %v", mem)
	}

	// Restart: everything is still there.
	s.stop()
	s = start(t, bin, dbURL, root)
	waitFor("gina@acme.com", "Travel budget,Expenses")
	return s
}
