package main_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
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
	bin := build(t)
	s := endToEnd(t, bin, dbURL)
	rotateAdmin(t, s, bin, dbURL)
}

// testVersion is stamped into the test binary, as the Dockerfile stamps
// a release's.
const testVersion = "v0.0.0-e2e"

func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "quarry")
	if out, err := exec.Command("go", "build", "-ldflags", "-X main.version="+testVersion, "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func TestVersion(t *testing.T) {
	bin := build(t)
	for _, arg := range []string{"version", "--version", "-v"} {
		out, err := exec.Command(bin, arg).CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != testVersion {
			t.Errorf("quarry %s: %q %v", arg, out, err)
		}
	}
}

// TestEndToEndSQLite runs the same journey on the small tier: the server
// on one SQLite file, which must still hold everything after a restart.
func TestEndToEndSQLite(t *testing.T) {
	bin := build(t)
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
	rotateAdmin(t, s, bin, "sqlite://"+path)
}

const (
	admin  = "qry_e2e_admin_token_0123456789abcdef"
	admin2 = "qry_e2e_rotated_admin_token_0123456789"
	admin3 = "qry_e2e_stale_shell_admin_token_012345"
)

// rotateAdmin restarts the server with a new QUARRY_ADMIN_TOKEN: the new
// one works and the old one no longer does, and the old one cannot be
// brought back.
func rotateAdmin(t *testing.T, s *server, bin, dbURL string) {
	s.stop()
	root := t.TempDir()
	s = start(t, bin, dbURL, root, "QUARRY_ADMIN_TOKEN="+admin2)
	s.call("GET", "/v1/status", admin2, "", nil, 200)
	s.call("GET", "/v1/status", admin, "", nil, 401)
	s.stop()
	// A CLI command run with another value must not rotate the token: only
	// serve imports QUARRY_ADMIN_TOKEN, so the server's token still works.
	tok := exec.Command(bin, "token", "create", "-kind", "service")
	tok.Env = append(os.Environ(), "QUARRY_DATABASE_URL="+dbURL, "QUARRY_ADMIN_TOKEN="+admin3)
	if out, err := tok.CombinedOutput(); err != nil {
		t.Fatalf("token create with a different admin token: %v\n%s", err, out)
	}
	s = start(t, bin, dbURL, root, "QUARRY_ADMIN_TOKEN="+admin2)
	s.call("GET", "/v1/status", admin2, "", nil, 200)
	s.call("GET", "/v1/status", admin3, "", nil, 401)
	s.stop()
	cmd := exec.Command(bin, "serve")
	cmd.Env = append(os.Environ(), "QUARRY_DATABASE_URL="+dbURL, "QUARRY_ADDR=127.0.0.1:0", "QUARRY_HASH_DIMS=64", "QUARRY_ADMIN_TOKEN="+admin)
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "revoked") {
		t.Fatalf("starting with a revoked admin token: %v\n%s", err, out)
	}
}

type server struct {
	t    *testing.T
	base string
	addr string
	bin  string
	cmd  *exec.Cmd
}

// start runs quarry serve; env entries override the defaults.
func start(t *testing.T, bin, dbURL, root string, env ...string) *server {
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
	cmd.Env = append(cmd.Env, env...)
	var logs bytes.Buffer
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{t: t, base: "http://" + addr, addr: addr, bin: bin, cmd: cmd}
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

// stop interrupts the server, which must shut down cleanly.
func (s *server) stop() {
	if s.cmd.Process != nil && s.cmd.ProcessState == nil {
		s.cmd.Process.Signal(os.Interrupt)
		if err := s.cmd.Wait(); err != nil {
			s.t.Errorf("the server did not exit cleanly on interrupt: %v", err)
		}
	}
}

// healthy runs quarry healthcheck against the server's address.
func (s *server) healthy() bool {
	cmd := exec.Command(s.bin, "healthcheck")
	cmd.Env = append(os.Environ(), "QUARRY_ADDR="+s.addr)
	return cmd.Run() == nil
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
	if !s.healthy() {
		t.Fatal("quarry healthcheck: not ready")
	}
	s.call("GET", "/readyz", "", "", nil, 200)

	// A folder must say who may read it.
	s.call("POST", "/v1/sources", admin, "", map[string]any{"kind": "files", "name": "handbook",
		"config": map[string]any{"path": filepath.Join(root, "handbook")}}, 400)
	folder := s.call("POST", "/v1/sources", admin, "", map[string]any{"kind": "files", "name": "handbook",
		"config": map[string]any{"path": filepath.Join(root, "handbook"), "acl": []string{"public"}}}, 201)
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
	init := s.call("POST", "/mcp", svc, "bob@acme.com", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "e2e", "version": "1"}}}, 200)
	if info, _ := init["result"].(map[string]any)["serverInfo"].(map[string]any); info["version"] != testVersion {
		t.Errorf("MCP server version %v, want the binary's %s", info["version"], testVersion)
	}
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
	if s.healthy() {
		t.Error("quarry healthcheck passed with the server stopped")
	}
	s = start(t, bin, dbURL, root)
	waitFor("gina@acme.com", "Travel budget,Expenses")
	return s
}

// quarry settings shows each setting, where it came from, and no secret;
// a settings file with an unknown key stops the server before it starts.
func TestSettingsCommand(t *testing.T) {
	bin := build(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "quarry.yaml")
	if err := os.WriteFile(file, []byte("sync:\n  workers: 3\nserver:\n  tenant: acme\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := []string{"PATH=" + os.Getenv("PATH"), "QUARRY_DATABASE_URL=postgres://quarry:hunter2@db/quarry",
		"QUARRY_ADMIN_TOKEN=qry_secret_admin_token_0123456789", "QUARRY_SYNC_WORKERS=4"}
	for _, args := range [][]string{{"settings", "--config", file}, {"settings", "--config=" + file}, {"config", "show", "-config", file}} {
		cmd := exec.Command(bin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
		for _, secret := range []string{"hunter2", "qry_secret_admin_token"} {
			if strings.Contains(string(out), secret) {
				t.Fatalf("%v shows a secret:\n%s", args, out)
			}
		}
		for _, want := range []string{"server.tenant", "acme", "env QUARRY_SYNC_WORKERS", "auth.admin_token", "(set, hidden)"} {
			if !strings.Contains(string(out), want) {
				t.Errorf("%v lacks %q:\n%s", args, want, out)
			}
		}
	}
	// QUARRY_CONFIG names the file too.
	cmd := exec.Command(bin, "settings")
	cmd.Env = append(env, "QUARRY_CONFIG="+file)
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "acme") {
		t.Errorf("settings with QUARRY_CONFIG: %v\n%s", err, out)
	}

	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("server:\n  adress: 0.0.0.0:7700\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd = exec.Command(bin, "serve", "--config", bad)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), `unknown setting "server.adress"`) {
		t.Errorf("serve with a misspelt key: %v\n%s", err, out)
	}
}

// A server killed part way through a push leaves nothing that holds up the
// next one: the push is taken as soon as the server is back.
func TestAPushAfterAKilledServer(t *testing.T) {
	dbURL := testdb.URL(t)
	bin := build(t)
	t.Run("Postgres", func(t *testing.T) { pushAfterKill(t, bin, dbURL) })
	t.Run("SQLite", func(t *testing.T) { pushAfterKill(t, bin, "sqlite://"+filepath.Join(t.TempDir(), "quarry.db")) })
}

func pushAfterKill(t *testing.T, bin, dbURL string) {
	// An embeddings endpoint that never answers for a document marked slow.
	pushing := make(chan struct{}, 1)
	release := make(chan struct{})
	embeddings := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Input []string }
		json.NewDecoder(r.Body).Decode(&in)
		data := make([]map[string]any, len(in.Input))
		for i, text := range in.Input {
			if strings.Contains(text, "slow") {
				pushing <- struct{}{}
				<-release
				return
			}
			data[i] = map[string]any{"index": i, "embedding": []float32{1, 0, 0}}
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer embeddings.Close()
	defer close(release)
	root := t.TempDir()
	env := []string{"QUARRY_EMBEDDINGS_URL=" + embeddings.URL, "QUARRY_EMBEDDINGS_MODEL=test"}
	s := start(t, bin, dbURL, root, env...)
	wiki := s.call("POST", "/v1/sources", admin, "", map[string]any{"kind": "push", "name": "wiki"}, 201)["id"].(string)
	path := "/v1/sources/" + wiki + "/documents"
	upsert := func(text string) map[string]any {
		return map[string]any{"upsert": []map[string]any{{"external_id": "1", "title": "Parking", "text": text, "acl": []string{"public"}}}}
	}
	go func() {
		b, _ := json.Marshal(upsert("slow"))
		req, _ := http.NewRequest("POST", s.base+path, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+admin)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-pushing
	s.cmd.Process.Kill()
	s.cmd.Wait()
	s = start(t, bin, dbURL, root, env...)
	began := time.Now()
	s.call("POST", path, admin, "", upsert("north garage"), 200)
	if took := time.Since(began); took > 14*time.Second {
		t.Errorf("the push after the crash took %s", took)
	}
	if got := titlesOf(s.call("POST", "/v1/search", admin, "", map[string]any{"query": "garage"}, 200)); got != "Parking" {
		t.Errorf("found %q", got)
	}
}
