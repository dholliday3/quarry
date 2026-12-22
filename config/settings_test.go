package config

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// clearEnv unsets every QUARRY_ variable for the test, and every PG one, which
// the Postgres driver reads, so the developer's own environment cannot change
// what the loader sees.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "QUARRY_") || strings.HasPrefix(k, "PG") {
			t.Setenv(k, "") // restores the value after the test
			os.Unsetenv(k)
		}
	}
}

func writeFile(t *testing.T, body string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "quarry.yaml")
	if err := os.WriteFile(path, []byte(body), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPrecedence(t *testing.T) {
	clearEnv(t)
	path := writeFile(t, `
server:
  addr: 127.0.0.1:9000
  tenant: acme
database:
  url: postgres://quarry@db/quarry
sync:
  workers: 5
search:
  hybrid_alpha: 0.7
connectors:
  files:
    root: /srv/files
`, 0o600)
	t.Setenv("QUARRY_SYNC_WORKERS", "7")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Server.Addr != "127.0.0.1:9000" || c.Server.Tenant != "acme" || c.Search.HybridAlpha != 0.7 || c.Connectors.Files.Root != "/srv/files" {
		t.Errorf("file values not applied: %+v", c.Server)
	}
	if c.Sync.Workers != 7 {
		t.Errorf("workers %d: the environment must win over the file", c.Sync.Workers)
	}
	if c.Sync.IntervalSecs != 900 || c.Server.LogLevel != "info" {
		t.Errorf("defaults not kept: %d %q", c.Sync.IntervalSecs, c.Server.LogLevel)
	}
	for key, want := range map[string]string{"server.addr": SourceFile, "sync.workers": SourceEnv, "sync.interval_secs": SourceDefault} {
		if got := c.Sources[key]; got != want {
			t.Errorf("source of %s: %q, want %q", key, got, want)
		}
	}
	if c.File != path {
		t.Errorf("File %q", c.File)
	}
	// A variable set to empty is unset: the file's value stands, so an
	// empty variable (QUARRY_ADDR= in the Docker image) cannot clear it.
	t.Setenv("QUARRY_ADDR", "")
	t.Setenv("QUARRY_FILES_ROOT", "  ")
	if c, err = Load(path); err != nil || c.Server.Addr != "127.0.0.1:9000" || c.Connectors.Files.Root != "/srv/files" || c.Sources["server.addr"] != SourceFile {
		t.Errorf("an empty variable changed the file's value: %q %q, %v", c.Server.Addr, c.Connectors.Files.Root, err)
	}
	// QUARRY_CONFIG names the file for quarry serve.
	t.Setenv(FileEnv, path)
	if c, err = fromEnv(); err != nil || c.Server.Tenant != "acme" {
		t.Errorf("with QUARRY_CONFIG: %q, %v", c.Server.Tenant, err)
	}
}

// Every variable Quarry read before the settings file keeps its meaning.
func TestEveryEarlierVariable(t *testing.T) {
	earlier := []string{"QUARRY_DATABASE_URL", "QUARRY_ADDR", "QUARRY_ADMIN_TOKEN", "QUARRY_MASTER_KEY", "QUARRY_FILES_ROOT",
		"QUARRY_EMBEDDINGS_URL", "QUARRY_EMBEDDINGS_MODEL", "QUARRY_EMBEDDINGS_KEY", "QUARRY_EMBEDDINGS_QUERY_PREFIX",
		"QUARRY_EMBEDDINGS_PASSAGE_PREFIX", "QUARRY_EMBEDDINGS_CONCURRENCY", "QUARRY_FUSION", "QUARRY_HYBRID_ALPHA",
		"QUARRY_QUERY_CACHE_SIZE", "QUARRY_QUERY_CACHE_TTL_SECS", "QUARRY_MIN_SIMILARITY", "QUARRY_SEARCH_REQUIRE_BM25",
		"QUARRY_ASSIST_URL", "QUARRY_ASSIST_MODEL", "QUARRY_ASSIST_KEY", "QUARRY_ASSIST_CONCURRENCY", "QUARRY_RERANK_PROVIDER",
		"QUARRY_RERANK_KEY", "QUARRY_RERANK_MODEL", "QUARRY_RERANK_URL", "QUARRY_SYNC_INTERVAL_SECS", "QUARRY_SYNC_WORKERS",
		"QUARRY_SEARCH_LOG_DAYS", "QUARRY_ALLOW_CUSTOM_ENDPOINTS", "QUARRY_DATABASE_POOL_SIZE", "QUARRY_LOG_LEVEL",
		"QUARRY_TENANT", "QUARRY_HASH_DIMS"}
	envs := map[string]bool{}
	for _, s := range Settings() {
		envs[s.Env] = true
	}
	for _, e := range earlier {
		if !envs[e] {
			t.Errorf("%s is no longer read", e)
		}
	}
}

func TestFileErrors(t *testing.T) {
	clearEnv(t)
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	for _, c := range []struct{ name, body, want string }{
		{"unknown key", "server:\n  adress: 0.0.0.0:7700\n", `unknown setting "server.adress"`},
		{"unknown section", "servers:\n  addr: x\n", `unknown setting "servers"`},
		{"unknown nested key", "connectors:\n  files:\n    rot: /srv\n", `unknown setting "connectors.files.rot"`},
		{"wrong type", "sync:\n  workers: many\n", "sync.workers: must be a whole number"},
		{"negative", "sync:\n  workers: -1\n", "sync.workers must be 0 or more"},
		{"bool", "search:\n  require_bm25: maybe\n", "search.require_bm25: must be true or false"},
		{"section as value", "server: 7700\n", "server must be a mapping"},
		{"list for a value", "server:\n  addr: [a, b]\n", "server.addr takes a single value"},
		{"not yaml", "server: [\n", "settings file"},
		{"two documents", "server:\n  addr: a\n---\naccess:\n  list_all_sources: true\n", "line 3: holds more than one YAML document"},
		{"two documents, second empty", "server:\n  addr: a\n---\n", "more than one YAML document"},
		{"bad yaml line", "server:\n  addr: a\n bad: [\n", "not valid YAML"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load(writeFile(t, c.body, 0o600))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error %v, want one with %q", err, c.want)
			}
		})
	}
	// A parse error names the line, never the text the parser choked on:
	// it can be a secret, and the message goes to logs.
	for _, body := range []string{
		"auth:\n  admin_token: *Hunter2Secret\n",
		"auth:\n  admin_token: \"Hunter2Secret\n",
		"auth:\n  admin_token: Hunter2Secret: x\n",
		"auth:\n  admin_token: [Hunter2Secret\n",
	} {
		_, err := Load(writeFile(t, body, 0o600))
		if err == nil || strings.Contains(err.Error(), "Hunter2") {
			t.Errorf("%q: error %v", body, err)
		}
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Error("a missing settings file must fail")
	}
	// An empty file, or one with every section empty, is fine.
	for _, body := range []string{"", "# nothing\n", "server:\nsearch:\n", "---\nserver:\n"} {
		if _, err := Load(writeFile(t, body, 0o600)); err != nil {
			t.Errorf("%q: %v", body, err)
		}
	}
}

func TestNotes(t *testing.T) {
	clearEnv(t)
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	t.Setenv("QUARRY_ADRESS", "0.0.0.0:7700")
	t.Setenv("QUARRY_SOURCE_GITHUB_TOKEN", "ghp_x") // an env: reference's value
	t.Setenv("QUARRY_TEST_DATABASE_URL", "postgres://x")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Notes) != 1 || !strings.Contains(c.Notes[0], "QUARRY_ADRESS") {
		t.Errorf("notes %q, want one about QUARRY_ADRESS", c.Notes)
	}

	clearEnv(t)
	secret := "auth:\n  admin_token: qry_0123456789abcdef0123456789\ndatabase:\n  url: postgres://quarry@db/quarry\n"
	if c, err = Load(writeFile(t, secret, 0o644)); err != nil {
		t.Fatal(err)
	}
	if len(c.Notes) != 1 || !strings.Contains(c.Notes[0], "can be read by other users") {
		t.Errorf("a readable file with a secret: notes %q", c.Notes)
	}
	if c, err = Load(writeFile(t, secret, 0o600)); err != nil || len(c.Notes) != 0 {
		t.Errorf("a private file: notes %q, %v", c.Notes, err)
	}
	// A password in the database URL is a secret too.
	if c, err = Load(writeFile(t, "database:\n  url: postgres://quarry:pw@db/quarry\n", 0o644)); err != nil || len(c.Notes) != 1 {
		t.Errorf("a readable file with a database password: notes %q, %v", c.Notes, err)
	}
	if c, err = Load(writeFile(t, "database:\n  url: postgres://quarry@db/quarry\n", 0o644)); err != nil || len(c.Notes) != 0 {
		t.Errorf("a readable file without secrets: notes %q, %v", c.Notes, err)
	}
}

func TestShow(t *testing.T) {
	clearEnv(t)
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry:hunter2@db/quarry")
	t.Setenv("QUARRY_ADMIN_TOKEN", "qry_0123456789abcdef0123456789")
	path := writeFile(t, "sync:\n  workers: 3\n", 0o600)
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := c.Show(&b); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, secret := range []string{"hunter2", "qry_0123456789abcdef0123456789"} {
		if strings.Contains(out, secret) {
			t.Errorf("settings output shows a secret: %s", out)
		}
	}
	for _, want := range []string{"settings file: " + path, "auth.admin_token", "(set, hidden)", "env QUARRY_ADMIN_TOKEN",
		"postgres://quarry:hidden@db/quarry", "sync.workers", "file", "server.addr"} {
		if !strings.Contains(out, want) {
			t.Errorf("settings output lacks %q:\n%s", want, out)
		}
	}
}

func TestSecurityOptIns(t *testing.T) {
	c := Defaults()
	if got := c.SecurityOptIns(); len(got) != 0 {
		t.Errorf("the defaults loosen %v", got)
	}
	c.Connectors.AllowCustomEndpoints = true
	c.Connectors.Files.DefaultACL = []string{"public"}
	c.Connectors.Intercom.ConversationAccess = "workspace"
	c.Access.ListAllSources = true
	got := map[string]string{}
	for _, o := range c.SecurityOptIns() {
		got[o.Key] = o.Message
	}
	for key, env := range map[string]string{
		"connectors.allow_custom_endpoints":       "QUARRY_ALLOW_CUSTOM_ENDPOINTS",
		"connectors.files.default_acl":            "QUARRY_FILES_DEFAULT_ACL",
		"connectors.intercom.conversation_access": "QUARRY_INTERCOM_CONVERSATION_ACCESS",
		"access.list_all_sources":                 "QUARRY_LIST_ALL_SOURCES",
	} {
		if !strings.Contains(got[key], env) {
			t.Errorf("no opt-in warning naming %s: %v", env, got)
		}
	}
	if len(got) != 4 {
		t.Errorf("opt-ins %v", got)
	}
}

// docRow matches a setting's row in docs/settings.md:
// | `key` | `QUARRY_X` | default | what it does | opt-in |
var docRow = regexp.MustCompile("^\\|\\s*`([a-z0-9_.]+)`\\s*\\|\\s*`(QUARRY_[A-Z0-9_]+)`\\s*\\|([^|]*)\\|")

// TestDocs keeps docs/settings.md and the settings in step: every setting
// has a row with its variable and default, and every row is a setting.
func TestDocs(t *testing.T) {
	data, err := os.ReadFile("../docs/settings.md")
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string][2]string{}
	for line := range strings.SplitSeq(string(data), "\n") {
		m := docRow.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if _, dup := rows[m[1]]; dup {
			t.Errorf("docs/settings.md lists %s twice", m[1])
		}
		def := strings.Trim(strings.TrimSpace(m[3]), "`")
		if def == "(none)" {
			def = ""
		}
		rows[m[1]] = [2]string{m[2], def}
	}
	for _, s := range Settings() {
		row, ok := rows[s.Key]
		if !ok {
			t.Errorf("docs/settings.md has no row for %s (%s)", s.Key, s.Env)
			continue
		}
		if row[0] != s.Env {
			t.Errorf("docs/settings.md gives %s the variable %s, want %s", s.Key, row[0], s.Env)
		}
		if row[1] != s.Default {
			t.Errorf("docs/settings.md gives %s the default %q, want %q", s.Key, row[1], s.Default)
		}
		delete(rows, s.Key)
	}
	for key := range rows {
		t.Errorf("docs/settings.md lists %s, which is not a setting", key)
	}
}

// TestExample checks quarry.example.yaml: it loads as shipped (every
// setting commented out), and with every setting uncommented it sets each
// one, at its default. The older names of a setting stay out of it: they have
// no default, so uncommenting one would change the new name's.
func TestExample(t *testing.T) {
	clearEnv(t)
	data, err := os.ReadFile("../quarry.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := Read(writeFile(t, string(data), 0o600))
	if err != nil {
		t.Fatalf("the example as shipped: %v", err)
	}
	for key, src := range c.Sources {
		if src != SourceDefault {
			t.Errorf("the example as shipped sets %s; every setting should be commented out", key)
		}
	}
	setting := regexp.MustCompile(`(?m)^(\s*)# ([a-z0-9_]+:.*)$`)
	uncommented := setting.ReplaceAllString(string(data), "$1$2")
	c, err = Read(writeFile(t, uncommented, 0o600))
	if err != nil {
		t.Fatalf("the example uncommented: %v", err)
	}
	def := Defaults()
	for _, s := range Settings() {
		if strings.HasSuffix(s.Key, ".reconcile_hours") {
			if c.Sources[s.Key] == SourceFile {
				t.Errorf("quarry.example.yaml has %s, an older name", s.Key)
			}
			continue
		}
		if c.Sources[s.Key] != SourceFile {
			t.Errorf("quarry.example.yaml lacks %s", s.Key)
			continue
		}
		got, want := s.Value(&c), s.Value(&def)
		if got.Kind() == reflect.Slice && got.Len() == 0 && want.Len() == 0 {
			continue
		}
		if !reflect.DeepEqual(got.Interface(), want.Interface()) {
			t.Errorf("quarry.example.yaml sets %s to %v, not its default %v", s.Key, got, want)
		}
	}
}

// fromEnv loads the settings file QUARRY_CONFIG names, if any, and the
// environment, as quarry serve does.
func fromEnv() (Config, error) { return Load(os.Getenv(FileEnv)) }
