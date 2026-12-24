// Package connector is the contract between Quarry's core and the systems it
// indexes. A connector returns batches of events; the sync runner applies
// them and saves the cursor after each batch, so an interrupted sync resumes
// where it stopped. External connectors send the same events over HTTP to a
// push source. docs/connectors.md describes the contract in full, and the
// conformance package checks a connector against it.
package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Document is an item as a connector (or the push API) hands it in.
type Document struct {
	ExternalID string   `json:"external_id"`
	Title      string   `json:"title"`
	Text       string   `json:"text,omitempty"`
	URL        string   `json:"url,omitempty"`
	Author     string   `json:"author,omitempty"`
	UpdatedAt  int64    `json:"updated_at,omitempty"` // Unix seconds
	ACL        []string `json:"acl"`
	// File, when Text is empty, is extracted by its extension (PDF, Office...).
	File *File `json:"file,omitempty"`
}

// File carries raw bytes; over JSON, base64 in content_base64.
type File struct {
	Name    string `json:"name"`
	Content []byte `json:"content_base64"`
}

// Event is one of Upsert, Delete, Retain, RetainRange, SetACL, Group,
// Person.
type Event interface{ event() }

// Upsert adds or replaces a document.
type Upsert struct{ Doc Document }

// Delete removes one document by its id at the source.
type Delete struct{ ExternalID string }

// Retain lists every document the source has now; the rest of the source
// is removed. Send only after reading the whole source.
type Retain struct{ Keep []string }

// RetainRange lists every document whose external id is in [From, To)
// (no upper bound when To is empty); the others in that range are removed.
type RetainRange struct {
	From string
	To   string
	Keep []string
}

// SetACL replaces the ACL of a document already stored, leaving its text
// as it is; an id not stored is ignored. It lets a prune refresh
// permissions from a slim listing without reading any content again.
type SetACL struct {
	ExternalID string
	ACL        []string
}

// Group is the full membership of a group token, as emails. It replaces what
// this source said before about that group.
type Group struct {
	Group   string
	Members []string
}

// Person gives a display name.
type Person struct{ Email, Name string }

func (Upsert) event()      {}
func (Delete) event()      {}
func (Retain) event()      {}
func (RetainRange) event() {}
func (SetACL) event()      {}
func (Group) event()       {}
func (Person) event()      {}

// Batch is what one call returns. Events are applied in order; Cursor is
// saved after they are, and handed back on the next call.
type Batch struct {
	Events []Event
	Cursor string
	// More says another batch follows in this run.
	More bool
}

type Connector interface {
	NextBatch(ctx context.Context, cursor string) (Batch, error)
}

// Fetcher is implemented by connectors that can read one item live. Sources
// in index-only mode keep no full text in Quarry; fetching a document reads
// it from the source through this method. The returned document carries the
// item's current ACL, which Quarry checks along with the stored one.
// ErrGone means the item no longer exists.
type Fetcher interface {
	Fetch(ctx context.Context, externalID string) (Document, error)
}

// ErrGone is returned by Fetch for an item the source no longer has.
var ErrGone = errors.New("item no longer exists at the source")

// Env is what the server gives every connector.
type Env struct {
	HTTP *http.Client
	Log  *slog.Logger
	// AllowCustomEndpoints lets a source config point an API base URL
	// somewhere other than the vendor's; for tests and proxies only.
	AllowCustomEndpoints bool
	// FilesRoot confines the files connector; empty disables it.
	FilesRoot string
	// FilesDefaultACL is the acl of files sources that set none
	// (connectors.files.default_acl). Empty means such a source is
	// refused: who may read a folder is never assumed.
	FilesDefaultACL []string
	// PruneHours is the server's default prune_hours by source kind
	// (connectors.<kind>.prune_hours); a source's own config wins, and a
	// kind not here uses the connector's own default. See PruneEvery.
	PruneHours map[string]int
	// IntercomConversationAccess is the conversation_access of Intercom
	// sources that set none (connectors.intercom.conversation_access);
	// empty means "assigned".
	IntercomConversationAccess string
	// StoredConfig says the config was accepted when its source was made
	// and is now read again for a sync or a live read. Env.DecodeConfig
	// then logs unknown keys and ignores them instead of refusing them: a
	// stray key stored before keys were checked must not stop a source
	// until an admin edits its config (PATCH /v1/sources/{id}).
	StoredConfig bool
}

// Factory builds a connector from a source's config, with secret references
// already resolved.
type Factory func(config json.RawMessage, env Env) (Connector, error)

// Registry maps source kinds to factories.
type Registry struct {
	mu        sync.RWMutex
	factories map[string]Factory
	secrets   map[string][]string
}

func NewRegistry() *Registry {
	r := &Registry{factories: map[string]Factory{}, secrets: map[string][]string{}}
	r.Register("push", func(json.RawMessage, Env) (Connector, error) { return push{}, nil })
	return r
}

// Register adds a kind of source. secrets are the top-level keys of its
// config that hold credentials: the API takes them only as references and
// never shows them.
func (r *Registry) Register(kind string, f Factory, secrets ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.factories[kind], r.secrets[kind] = f, secrets
}

// Secrets returns the keys of a kind's config that hold credentials.
func (r *Registry) Secrets(kind string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.secrets[kind]
}

func (r *Registry) Build(kind string, config json.RawMessage, env Env) (Connector, error) {
	r.mu.RLock()
	f, ok := r.factories[kind]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown source kind %q; expected one of %v", kind, r.Kinds())
	}
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}
	return f(config, env)
}

func (r *Registry) Kinds() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	kinds := make([]string, 0, len(r.factories))
	for k := range r.factories {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	return kinds
}

// push sources receive events over HTTP; there is nothing to pull.
type push struct{}

func (push) NextBatch(_ context.Context, cursor string) (Batch, error) {
	return Batch{Cursor: cursor}, nil
}

// Endpoint returns the API base a source may use: the vendor's default,
// unless custom endpoints are allowed and the config names one.
func (e Env) Endpoint(configured, vendor string) (string, error) {
	if configured == "" || configured == vendor {
		return vendor, nil
	}
	if !e.AllowCustomEndpoints {
		return "", fmt.Errorf("custom endpoint %q is not allowed; set QUARRY_ALLOW_CUSTOM_ENDPOINTS for tests or proxies", configured)
	}
	return configured, nil
}

// ServerKeys are config keys the server itself reads from any source's
// config; connectors do not see them, and DecodeConfig lets them through.
var ServerKeys = []string{"group_namespaces"}

// DecodeConfig reads a source's config into v, refusing keys v does not
// have (besides ServerKeys): a misspelt setting must not quietly fall back
// to a default, which is often the widest one (every repository, every
// channel, public).
func DecodeConfig(config json.RawMessage, v any) error {
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}
	var keys map[string]json.RawMessage
	if json.Unmarshal(config, &keys) == nil {
		trimmed := false
		for _, k := range ServerKeys {
			if _, ok := keys[k]; ok {
				delete(keys, k)
				trimmed = true
			}
		}
		if trimmed {
			var err error
			if config, err = json.Marshal(keys); err != nil {
				return err
			}
		}
	}
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("config holds more than one JSON value")
	}
	return nil
}

// DecodeConfig reads a source's config into v as the package's
// DecodeConfig does, except that for a StoredConfig unknown keys are
// logged, by name only, and ignored.
func (e Env) DecodeConfig(config json.RawMessage, v any) error {
	err := DecodeConfig(config, v)
	if err == nil || !e.StoredConfig || !strings.HasPrefix(err.Error(), unknownFieldPrefix) {
		return err
	}
	// Start again from the zero value: the strict decode stopped midway.
	rv := reflect.ValueOf(v).Elem()
	rv.Set(reflect.Zero(rv.Type()))
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}
	if err := json.Unmarshal(config, v); err != nil {
		return err
	}
	keys := unknownKeys(config, rv.Type())
	if len(keys) == 0 {
		// A key inside a nested object; the error names it.
		name, _ := strconv.Unquote(strings.TrimPrefix(err.Error(), unknownFieldPrefix))
		keys = []string{name}
	}
	log := e.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	log.Warn("the source's config has keys this version does not read; ignoring them", "keys", keys)
	return nil
}

// unknownFieldPrefix starts encoding/json's error for a key a struct does
// not have, when unknown fields are disallowed.
const unknownFieldPrefix = "json: unknown field "

// unknownKeys lists config's top-level keys that no field of t (a struct,
// with its embedded structs) takes, nor the server; encoding/json matches
// names without regard to case, and so does this.
func unknownKeys(config json.RawMessage, t reflect.Type) []string {
	var obj map[string]json.RawMessage
	if json.Unmarshal(config, &obj) != nil || t.Kind() != reflect.Struct {
		return nil
	}
	var names []string
	var collect func(reflect.Type)
	collect = func(t reflect.Type) {
		for f := range t.Fields() {
			tag := f.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if f.Anonymous && name == "" && ft.Kind() == reflect.Struct {
				collect(ft)
				continue
			}
			if !f.IsExported() {
				continue
			}
			if name == "" {
				name = f.Name
			}
			names = append(names, name)
		}
	}
	collect(t)
	names = append(names, ServerKeys...)
	var out []string
	for k := range obj {
		if !slices.ContainsFunc(names, func(n string) bool { return strings.EqualFold(n, k) }) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}
