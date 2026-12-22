// Package config reads Quarry's settings: built-in defaults, then an
// optional YAML settings file, then QUARRY_* environment variables, each
// overriding the one before. docs/settings.md lists every setting.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/dholliday3/quarry/rerank"
)

// DefaultAddr is where the server listens unless server.addr says
// otherwise.
const DefaultAddr = "127.0.0.1:7700"

// FileEnv names the variable that points at the settings file, for
// commands run without --config.
const FileEnv = "QUARRY_CONFIG"

// Where a setting's value came from.
const (
	SourceDefault = "default"
	SourceFile    = "file"
	SourceEnv     = "env"
)

// maxPoolSize bounds database.pool_size, which is passed on as an int32.
const maxPoolSize = 10000

// Setting describes one setting: its file key, variable and default, and
// where in a Config it lives.
type Setting struct {
	Key     string // dotted file key, such as server.addr
	Env     string
	Default string
	// Secret is "" for plain values, "true" for secrets, "url" for a URL
	// whose password is the secret.
	Secret string
	index  []int
}

// Settings lists every setting in the order of Config's fields.
func Settings() []Setting {
	var out []Setting
	var walk func(t reflect.Type, prefix string, index []int)
	walk = func(t reflect.Type, prefix string, index []int) {
		for i := range t.NumField() {
			f := t.Field(i)
			name := f.Tag.Get("yaml")
			if name == "" || name == "-" {
				continue
			}
			idx := append(slices.Clone(index), i)
			if f.Type.Kind() == reflect.Struct {
				walk(f.Type, prefix+name+".", idx)
				continue
			}
			out = append(out, Setting{Key: prefix + name, Env: f.Tag.Get("env"), Default: f.Tag.Get("default"),
				Secret: f.Tag.Get("secret"), index: idx})
		}
	}
	walk(reflect.TypeFor[Config](), "", nil)
	return out
}

// Lookup returns the setting with this file key.
func Lookup(key string) (Setting, bool) {
	for _, s := range Settings() {
		if s.Key == key {
			return s, true
		}
	}
	return Setting{}, false
}

// Name is how messages name a setting: its variable and its file key, so
// an operator finds it whichever way they set it.
func (s Setting) Name() string { return s.Env + " (" + s.Key + ")" }

// name is Name for a key known to exist.
func name(key string) string {
	s, ok := Lookup(key)
	if !ok {
		panic("config: no setting " + key)
	}
	return s.Name()
}

// Value returns the setting's field in c.
func (s Setting) Value(c *Config) reflect.Value {
	return reflect.ValueOf(c).Elem().FieldByIndex(s.index)
}

// Defaults returns every setting at its built-in default.
func Defaults() Config {
	var c Config
	c.Sources = map[string]string{}
	for _, s := range Settings() {
		if err := set(s.Value(&c), s.Default); err != nil {
			panic("config: bad default for " + s.Key + ": " + err.Error())
		}
		c.Sources[s.Key] = SourceDefault
	}
	return c
}

// FromEnv reads the settings file QUARRY_CONFIG names, if any, and the
// environment. Every setting is listed in docs/settings.md.
func FromEnv() (Config, error) { return Load(os.Getenv(FileEnv)) }

// Load reads the settings file at path (none when path is empty), then
// the environment, and checks the result.
func Load(path string) (Config, error) {
	c, err := Read(path)
	if err != nil {
		return c, err
	}
	return c, c.validate()
}

// Read is Load without the checks that the settings make sense together:
// defaults, then the file, then the environment.
func Read(path string) (Config, error) {
	c := Defaults()
	if path = strings.TrimSpace(path); path != "" {
		if err := c.readFile(path); err != nil {
			return c, err
		}
	}
	if err := c.readEnv(); err != nil {
		return c, err
	}
	return c, nil
}

// readFile applies a settings file. Unknown keys and values of the wrong
// type are errors that name the key: a misspelt setting would otherwise
// quietly keep its default, which can be the wider one.
func (c *Config) readFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("settings file: %w", err)
	}
	c.File = path
	var doc yaml.Node
	docs := yaml.NewDecoder(bytes.NewReader(data))
	if err := docs.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return yamlError(path, err)
	}
	// A second document after --- would be ignored, and with it whatever
	// it sets; one file is one set of settings.
	var more yaml.Node
	if err := docs.Decode(&more); err == nil {
		return fmt.Errorf("settings file %s line %d: holds more than one YAML document (a --- line); put every setting in one", path, more.Line)
	} else if !errors.Is(err, io.EOF) {
		return yamlError(path, err)
	}
	if len(doc.Content) > 0 {
		if err := c.applyNode(path, doc.Content[0], reflect.ValueOf(c).Elem(), ""); err != nil {
			return err
		}
	}
	// The walk above gives the clearer message; decoding once more with
	// known fields only is a second guard against a key slipping by.
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var check Config
	if err := dec.Decode(&check); err != nil && !errors.Is(err, io.EOF) {
		return yamlError(path, err)
	}
	if c.holdsSecret() {
		if info, err := os.Stat(path); err == nil && runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
			c.Notes = append(c.Notes, fmt.Sprintf("settings file %s holds secrets and can be read by other users (mode %04o); make it private with chmod 600, or keep secrets in the environment instead", path, info.Mode().Perm()))
		}
	}
	return nil
}

// yamlLine finds the line numbers in a YAML parser's message.
var yamlLine = regexp.MustCompile(`line (\d+)`)

// yamlError reports a file the YAML parser refused by line alone. The
// parser's own message can quote the text it choked on, which may be a
// secret (an unknown anchor *Secret is reported by name), and the message
// goes to logs.
func yamlError(path string, err error) error {
	if m := yamlLine.FindStringSubmatch(err.Error()); m != nil {
		return fmt.Errorf("settings file %s line %s: not valid YAML or not a valid setting there (the parser's message is not shown, as it can quote a value)", path, m[1])
	}
	return fmt.Errorf("settings file %s: not valid YAML (the parser's message is not shown, as it can quote a value; check anchors and aliases such as *name)", path)
}

// applyNode sets the fields of v (a settings struct) from a YAML mapping.
func (c *Config) applyNode(path string, n *yaml.Node, v reflect.Value, prefix string) error {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!null" {
		return nil // a section with every key commented out
	}
	if n.Kind != yaml.MappingNode {
		where := "the settings file"
		if prefix != "" {
			where = strings.TrimSuffix(prefix, ".")
		}
		return fmt.Errorf("settings file %s line %d: %s must be a mapping of settings", path, n.Line, where)
	}
	t := v.Type()
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, val := n.Content[i], n.Content[i+1]
		field := -1
		var known []string
		for j := range t.NumField() {
			tag := t.Field(j).Tag.Get("yaml")
			if tag == "" || tag == "-" {
				continue
			}
			known = append(known, tag)
			if tag == k.Value {
				field = j
			}
		}
		key := prefix + k.Value
		if field < 0 {
			return fmt.Errorf("settings file %s line %d: unknown setting %q; %s takes %s (see docs/settings.md)", path, k.Line, key, sectionName(prefix), strings.Join(known, ", "))
		}
		fv := v.Field(field)
		if fv.Kind() == reflect.Struct {
			if err := c.applyNode(path, val, fv, key+"."); err != nil {
				return err
			}
			continue
		}
		if val.Kind == yaml.ScalarNode && val.Tag == "!!null" {
			continue // "key:" with no value: the default stands
		}
		if fv.Kind() == reflect.Slice && val.Kind == yaml.ScalarNode {
			// A single value, or a comma-separated list as in the variable.
			if err := set(fv, val.Value); err != nil {
				return fmt.Errorf("settings file %s line %d: %s: %v", path, val.Line, key, err)
			}
		} else {
			if val.Kind != yaml.ScalarNode && fv.Kind() != reflect.Slice {
				return fmt.Errorf("settings file %s line %d: %s takes a single value", path, val.Line, key)
			}
			if fv.Kind() == reflect.String && val.Tag != "!!str" {
				// Not a quoted or plain string: a number or true/false
				// meant as text is taken as written.
				fv.SetString(val.Value)
			} else if err := decodeNode(val, fv); err != nil {
				return fmt.Errorf("settings file %s line %d: %s: %v", path, val.Line, key, err)
			}
		}
		if fv.Kind() == reflect.Int && fv.Int() < 0 {
			return fmt.Errorf("settings file %s line %d: %s must be 0 or more", path, val.Line, key)
		}
		c.Sources[key] = SourceFile
	}
	return nil
}

func sectionName(prefix string) string {
	if prefix == "" {
		return "the file's top level"
	}
	return strings.TrimSuffix(prefix, ".")
}

// decodeNode decodes a YAML value into fv, with a message in plain words
// for a value of the wrong type.
func decodeNode(n *yaml.Node, fv reflect.Value) error {
	p := reflect.New(fv.Type())
	if err := n.Decode(p.Interface()); err != nil {
		switch fv.Kind() {
		case reflect.Int:
			return fmt.Errorf("must be a whole number, not %q", n.Value)
		case reflect.Float64:
			return fmt.Errorf("must be a number, not %q", n.Value)
		case reflect.Bool:
			return fmt.Errorf("must be true or false, not %q", n.Value)
		case reflect.Slice:
			return fmt.Errorf("must be a list of text values")
		}
		return err
	}
	fv.Set(p.Elem())
	return nil
}

// readEnv applies QUARRY_* variables, and notes any that look like
// settings but are not: the environment is shared with other software, so
// an unknown name is a warning, not an error.
func (c *Config) readEnv() error {
	known := map[string]bool{}
	for _, s := range Settings() {
		known[s.Env] = true
		raw, ok := os.LookupEnv(s.Env)
		if !ok || strings.TrimSpace(raw) == "" {
			continue
		}
		v := raw
		if s.Secret != "true" {
			v = strings.TrimSpace(raw)
		}
		if err := set(s.Value(c), v); err != nil {
			return fmt.Errorf("%s %v", s.Env, err)
		}
		c.Sources[s.Key] = SourceEnv
	}
	var unknown []string
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(k, "QUARRY_") || known[k] || notSetting(k) || strings.TrimSpace(v) == "" {
			continue
		}
		unknown = append(unknown, k)
	}
	slices.Sort(unknown)
	for _, k := range unknown {
		c.Notes = append(c.Notes, fmt.Sprintf("%s is set but is not a Quarry setting; check its spelling against docs/settings.md", k))
	}
	return nil
}

// notSetting says whether a QUARRY_ variable is one Quarry reads for
// something other than a setting, or reports on its own.
func notSetting(k string) bool {
	switch k {
	case FileEnv, "QUARRY_SEARCH": // QUARRY_SEARCH: validate names it
		return true
	}
	for _, p := range []string{
		"QUARRY_SOURCE_",   // values for env: references in source configs
		"QUARRY_TEST_",     // the test suite
		"QUARRY_BENCH_",    // quarry-bench
		"QUARRY_TYPESENSE", // removed; validate names it
	} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// set parses s into v by v's type. Whole numbers are never negative.
func set(v reflect.Value, s string) error {
	switch v.Kind() {
	case reflect.String:
		v.SetString(s)
	case reflect.Int:
		if s == "" {
			v.SetInt(0)
			return nil
		}
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 0 {
			return fmt.Errorf("must be a whole number, 0 or more, not %q", s)
		}
		v.SetInt(int64(n))
	case reflect.Float64:
		if s == "" {
			v.SetFloat(0)
			return nil
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return fmt.Errorf("must be a number, not %q", s)
		}
		v.SetFloat(f)
	case reflect.Bool:
		if s == "" {
			v.SetBool(false)
			return nil
		}
		b, err := strconv.ParseBool(strings.TrimSpace(s))
		if err != nil {
			return fmt.Errorf("must be true or false, not %q", s)
		}
		v.SetBool(b)
	case reflect.Slice:
		var list []string
		for _, item := range strings.Split(s, ",") {
			if item = strings.TrimSpace(item); item != "" {
				list = append(list, item)
			}
		}
		v.Set(reflect.ValueOf(list))
	default:
		return fmt.Errorf("unsupported setting type %s", v.Type())
	}
	return nil
}

// holdsSecret says whether the settings file set a secret.
func (c *Config) holdsSecret() bool {
	for _, s := range Settings() {
		if c.Sources[s.Key] != SourceFile {
			continue
		}
		switch s.Secret {
		case "true":
			// An empty value in the file sets nothing secret.
			if s.Value(c).String() != "" {
				return true
			}
		case "url":
			if _, secret := redactDatabaseURL(s.Value(c).String()); secret {
				return true
			}
		}
	}
	return false
}

// IsSet says whether a setting was given in the file or the environment,
// rather than left at its default.
func (c *Config) IsSet(key string) bool {
	src, ok := c.Sources[key]
	return ok && src != SourceDefault
}

func (c *Config) validate() error {
	c.Database.URL = strings.TrimSpace(c.Database.URL)
	c.Embeddings.URL = strings.TrimSpace(c.Embeddings.URL)
	c.Assist.URL = strings.TrimSpace(c.Assist.URL)
	c.Assist.Model = strings.TrimSpace(c.Assist.Model)
	c.Rerank.URL = strings.TrimSpace(c.Rerank.URL)
	if c.Database.PoolSize > maxPoolSize {
		return fmt.Errorf("%s must be at most %d", name("database.pool_size"), maxPoolSize)
	}
	var err error
	if c.SQLitePath, err = SQLitePath(c.Database.URL); err != nil {
		return err
	}
	if c.SQLitePath != "" {
		// An absolute path, so the server and the CLI open the same file
		// from any directory, and the logs say which.
		if c.SQLitePath, err = filepath.Abs(c.SQLitePath); err != nil {
			return fmt.Errorf("QUARRY_DATABASE_URL: %w", err)
		}
		if !c.IsSet("database.pool_size") {
			c.Database.PoolSize = 0 // the SQLite default: a few read connections
		}
	}
	if c.Sync.IntervalSecs == 0 {
		// The runner would read 0 as its own default, 15 minutes; say so
		// rather than quietly sync on another schedule than the one set.
		return fmt.Errorf("%s must be 1 or more; scheduled syncs cannot be turned off, only spaced out", name("sync.interval_secs"))
	}
	if (c.Assist.URL == "") != (c.Assist.Model == "") || (c.Assist.Key != "" && c.Assist.URL == "") {
		return fmt.Errorf("set both QUARRY_ASSIST_URL and QUARRY_ASSIST_MODEL (assist.url and assist.model, and assist.key if it needs one), or none")
	}
	if err := httpURL("assist.url", c.Assist.URL, "https://api.openai.com/v1"); err != nil {
		return err
	}
	if c.Assist.URL != "" && c.Assist.Concurrency < 1 {
		return fmt.Errorf("%s must be 1 or more", name("assist.concurrency"))
	}
	for _, k := range []string{"embeddings.concurrency", "embeddings.query_timeout_secs", "embeddings.hash_dims", "search.default_limit", "search.max_limit",
		"search.passages_per_document", "changes.keep_days", "assist.rewrite_timeout_secs", "assist.pick_timeout_secs", "assist.max_candidates",
		"rerank.timeout_secs", "limits.max_query_bytes", "limits.max_filter_values", "fetch.reader_ttl_secs",
		"parse.max_file_bytes", "parse.max_text_bytes", "parse.pdf_timeout_secs", "connectors.http_timeout_secs"} {
		s, _ := Lookup(k)
		if s.Value(c).Int() < 1 {
			return fmt.Errorf("%s must be 1 or more", s.Name())
		}
	}
	// Times are whole seconds, hours or days turned into durations; a huge
	// value would overflow into a negative one. These caps are far past any
	// sensible value, and well inside what a duration holds.
	const day, tenYears = 24 * 60 * 60, 10 * 365 * 24 * 60 * 60
	for _, b := range []struct {
		key  string
		max  int
		what string
	}{
		{"server.shutdown_grace_secs", day, "a day"},
		{"embeddings.query_timeout_secs", day, "a day"},
		{"assist.rewrite_timeout_secs", day, "a day"},
		{"assist.pick_timeout_secs", day, "a day"},
		{"rerank.timeout_secs", day, "a day"},
		{"parse.pdf_timeout_secs", day, "a day"},
		{"connectors.http_timeout_secs", day, "a day"},
		{"embeddings.query_cache_ttl_secs", tenYears, "10 years"},
		{"fetch.reader_ttl_secs", tenYears, "10 years"},
		{"sync.interval_secs", tenYears, "10 years"},
		{"search.log_days", 10 * 365, "10 years"},
		{"changes.keep_days", 10 * 365, "10 years"},
		{"connectors.github.prune_hours", 24 * 365, "a year"},
		{"connectors.github.reconcile_hours", 24 * 365, "a year"},
		{"connectors.google_drive.prune_hours", 24 * 365, "a year"},
		{"connectors.intercom.prune_hours", 24 * 365, "a year"},
		{"connectors.intercom.reconcile_hours", 24 * 365, "a year"},
		{"connectors.slack.prune_hours", 24 * 365, "a year"},
	} {
		s, _ := Lookup(b.key)
		if s.Value(c).Int() > int64(b.max) {
			return fmt.Errorf("%s must be at most %d (%s)", s.Name(), b.max, b.what)
		}
	}
	// reconcile_hours is prune_hours's older name.
	for _, kind := range []string{"github", "intercom"} {
		older, newer := "connectors."+kind+".reconcile_hours", "connectors."+kind+".prune_hours"
		if !c.IsSet(older) {
			continue
		}
		o, _ := Lookup(older)
		n, _ := Lookup(newer)
		if c.IsSet(newer) {
			c.Notes = append(c.Notes, fmt.Sprintf("both %s and %s are set; %s is the older name of %s, which wins: remove one",
				o.Name(), n.Name(), o.Key, n.Key))
			continue
		}
		n.Value(c).SetInt(o.Value(c).Int())
		c.Sources[newer] = "via " + o.Key
	}
	if c.Search.MaxLimit > MaxSearchLimit {
		return fmt.Errorf("%s must be at most %d", name("search.max_limit"), MaxSearchLimit)
	}
	if c.Search.DefaultLimit > c.Search.MaxLimit {
		return fmt.Errorf("%s must be at most %s, %d", name("search.default_limit"), name("search.max_limit"), c.Search.MaxLimit)
	}
	if c.Search.PassagesPerDocument > 10 {
		return fmt.Errorf("%s must be at most 10", name("search.passages_per_document"))
	}
	if c.Assist.MaxCandidates > 50 {
		return fmt.Errorf("%s must be at most 50: the model reads every candidate's passages", name("assist.max_candidates"))
	}
	if c.Limits.SearchBodyBytes < 1024 {
		return fmt.Errorf("%s must be at least 1024", name("limits.search_body_bytes"))
	}
	if c.Limits.MaxBodyBytes < 64<<10 {
		return fmt.Errorf("%s must be at least 65536", name("limits.max_body_bytes"))
	}
	if c.Parse.PDFMemoryBytes < 64<<20 {
		return fmt.Errorf("%s must be at least 67108864 (64 MiB): the parser itself needs that much", name("parse.pdf_memory_bytes"))
	}
	if a := c.Connectors.Intercom.ConversationAccess; a != "assigned" && a != "workspace" {
		return fmt.Errorf("%s must be assigned or workspace, not %q", name("connectors.intercom.conversation_access"), a)
	}
	if c.Database.URL == "" {
		return fmt.Errorf("%s is required", name("database.url"))
	}
	// Typesense was removed; an install still asking for it should hear so
	// rather than quietly search in Postgres.
	if s := os.Getenv("QUARRY_SEARCH"); s != "" && s != "postgres" {
		return fmt.Errorf("QUARRY_SEARCH=%s is no longer supported: Quarry searches in its database (Postgres or SQLite); unset QUARRY_SEARCH and the QUARRY_TYPESENSE_* settings", s)
	}
	if (c.Embeddings.URL == "") != (c.Embeddings.Model == "") || (c.Embeddings.Key != "" && c.Embeddings.URL == "") {
		return fmt.Errorf("set both QUARRY_EMBEDDINGS_URL and QUARRY_EMBEDDINGS_MODEL (embeddings.url and embeddings.model, and embeddings.key if it needs one), or none for the offline hashing embedder")
	}
	if err := httpURL("embeddings.url", c.Embeddings.URL, "https://api.openai.com/v1"); err != nil {
		return err
	}
	if c.Rerank.Provider == "" && (c.Rerank.URL != "" || c.Rerank.Key != "" || c.Rerank.Model != "") {
		return fmt.Errorf("QUARRY_RERANK_URL, _KEY and _MODEL (rerank.url, key and model) need QUARRY_RERANK_PROVIDER (rerank.provider)")
	}
	if _, known := rerank.Providers[c.Rerank.Provider]; c.Rerank.Provider != "" && !known && c.Rerank.URL == "" {
		return fmt.Errorf("%s must be cohere, voyage or jina, or set QUARRY_RERANK_URL (rerank.url)", name("rerank.provider"))
	}
	if err := httpURL("rerank.url", c.Rerank.URL, "https://api.cohere.com/v2"); err != nil {
		return err
	}
	if c.Search.MinSimilarity < 0 || c.Search.MinSimilarity >= 1 {
		return fmt.Errorf("%s must be at least 0 and below 1", name("search.min_similarity"))
	}
	if c.Search.HybridAlpha <= 0 || c.Search.HybridAlpha > 1 {
		return fmt.Errorf("%s must be above 0 and at most 1", name("search.hybrid_alpha"))
	}
	if c.Auth.AdminToken != "" && len(c.Auth.AdminToken) < 24 {
		return fmt.Errorf("%s must be at least 24 characters", name("auth.admin_token"))
	}
	return nil
}

// MaxSearchLimit is the most search.max_limit may be: each document
// returned costs index candidates and a stored-document check.
const MaxSearchLimit = 200

// httpURL checks that an endpoint setting, when set, is an http(s) URL
// with a host, so a typo fails at start rather than at the first request.
func httpURL(key, value, example string) error {
	if value == "" {
		return nil
	}
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return fmt.Errorf("%s must be an http(s) URL, such as %s", name(key), example)
	}
	return nil
}

// SQLitePath returns the file a sqlite: or file: database URL names, and
// "" for any other URL (Postgres). sqlite:///srv/quarry.db is the absolute
// path /srv/quarry.db; sqlite:quarry.db and sqlite:data/quarry.db are
// relative to the working directory; sqlite:///C:/data/quarry.db is
// C:/data/quarry.db on Windows. file: URLs are read the same way, and the
// scheme in any case.
func SQLitePath(dbURL string) (string, error) {
	scheme, rest, ok := strings.Cut(dbURL, ":")
	scheme = strings.ToLower(scheme)
	if !ok || (scheme != "sqlite" && scheme != "file") {
		return "", nil
	}
	bad := fmt.Errorf("QUARRY_DATABASE_URL %q: give a SQLite file as %s:///absolute/path.db or %s:relative/path.db", dbURL, scheme, scheme)
	if strings.ContainsAny(rest, "?#") {
		return "", bad // SQLite options such as mode=memory are not supported
	}
	if strings.HasPrefix(rest, "//") {
		host, path, _ := strings.Cut(rest[2:], "/")
		if host != "" && host != "localhost" {
			return "", bad
		}
		rest = "/" + path
	}
	path, err := url.PathUnescape(rest)
	if err != nil || path == "" || path == "/" || path == ":memory:" {
		return "", bad
	}
	if isDrive(path) {
		path = path[1:] // /C:/data/q.db is C:/data/q.db
	}
	return path, nil
}

// isDrive says whether path is a Windows drive path after a URL's slash:
// /C:/ or /C:\.
func isDrive(path string) bool {
	return len(path) >= 4 && path[0] == '/' && path[2] == ':' && (path[3] == '/' || path[3] == '\\') &&
		('a' <= path[1]|0x20 && path[1]|0x20 <= 'z')
}
