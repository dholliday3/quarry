// Package model holds the records Quarry keeps. Every other package speaks
// in these types.
package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Tenant struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// TokenKind says what a token may do; see package api for the rules.
type TokenKind string

const (
	// Admin manages sources, people, secrets and tokens of its tenant.
	Admin TokenKind = "admin"
	// Service is held by an agent platform; it searches for the person
	// named in each request.
	Service TokenKind = "service"
	// User is bound to one person and always acts as them.
	User TokenKind = "user"
	// Connector may only push events to one push source.
	Connector TokenKind = "connector"
)

func ParseTokenKind(s string) (TokenKind, error) {
	switch k := TokenKind(s); k {
	case Admin, Service, User, Connector:
		return k, nil
	}
	return "", fmt.Errorf("unknown token kind %q: expected admin, service, user or connector", s)
}

type Token struct {
	ID        string    `json:"id"`
	TenantID  string    `json:"-"`
	Kind      TokenKind `json:"kind"`
	Principal string    `json:"principal,omitempty"` // user tokens: the person
	SourceID  string    `json:"source_id,omitempty"` // connector tokens: the source
	// Sources limits a service or user token to these source ids: it
	// searches, fetches and lists only them. Empty means every source.
	Sources   []string  `json:"sources,omitempty"`
	Label     string    `json:"label,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	// ExpiresAt is when the token stops working; nil is never.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// Expired reports whether the token no longer works at now.
func (t Token) Expired(now time.Time) bool { return t.ExpiresAt != nil && !now.Before(*t.ExpiresAt) }

type Source struct {
	ID         string          `json:"id"`
	TenantID   string          `json:"-"`
	Kind       string          `json:"kind"`
	Name       string          `json:"name"`
	Config     json.RawMessage `json:"config,omitempty"`
	Cursor     string          `json:"-"`
	LastSyncAt *time.Time      `json:"last_sync_at"`
	LastError  string          `json:"last_error,omitempty"`
	// Syncing: a run holds the source's lease now.
	Syncing bool `json:"syncing"`
	// SyncRequested: someone asked for a run that has not started yet.
	SyncRequested bool `json:"sync_requested"`
	// ContentMode is Full (keep each document's text) or IndexOnly (keep
	// only passages and metadata; fetch reads the source live).
	ContentMode ContentMode `json:"content_mode"`
}

type ContentMode string

const (
	Full      ContentMode = "full"
	IndexOnly ContentMode = "index_only"
)

// Document is one searchable item from a source.
type Document struct {
	ID          string `json:"id"`
	TenantID    string `json:"-"`
	SourceID    string `json:"source_id"`
	ExternalID  string `json:"external_id"`
	Title       string `json:"title"`
	URL         string `json:"url,omitempty"`
	Author      string `json:"author,omitempty"`
	UpdatedAt   int64  `json:"updated_at,omitempty"` // Unix seconds; 0 when unknown
	ContentHash string `json:"-"`
	// VersionHash digests what readers see of the document (title, text,
	// url, author, update time), unlike ContentHash, which also covers how
	// it is indexed. Empty for a document not written since it was added.
	VersionHash string   `json:"-"`
	ACL         []string `json:"-"`
	Body        string   `json:"-"`
}

// Passage is one searchable piece of a document's text.
type Passage struct {
	ID         int64
	DocumentID string
	Ordinal    int
	Text       string
	Embedding  []float32
}

// DocumentID is stable: the same source item always gets the same id.
func DocumentID(sourceID, externalID string) string {
	sum := sha256.Sum256([]byte(sourceID + "\x1f" + externalID))
	return "doc_" + hex.EncodeToString(sum[:])[:24]
}

// MatchSources turns source ids, names and kinds (such as slack) into the
// ids of the sources among all they name. A value that names none is
// returned as unmatched.
func MatchSources(all []Source, values []string) (ids []string, unmatched string) {
	return match(all, values, func(src Source, v string) bool {
		return src.ID == v || strings.EqualFold(src.Name, v) || strings.EqualFold(src.Kind, v)
	})
}

// ExactSources is MatchSources for grants, such as a token's scope: a value
// must be a source's id or its exact name, so a scope never takes in more
// sources than were named.
func ExactSources(all []Source, values []string) (ids []string, unmatched string) {
	return match(all, values, func(src Source, v string) bool { return src.ID == v || src.Name == v })
}

func match(all []Source, values []string, is func(Source, string) bool) (ids []string, unmatched string) {
	for _, v := range values {
		v = strings.TrimSpace(v)
		found := false
		for _, src := range all {
			if is(src, v) {
				found = true
				if !slices.Contains(ids, src.ID) {
					ids = append(ids, src.ID)
				}
			}
		}
		if !found {
			return nil, v
		}
	}
	return ids, ""
}

// builtinNamespaces are the group namespaces built-in connectors own.
var builtinNamespaces = map[string][]string{
	"slack":         {"slack"},
	"google_drive":  {"google"},
	"google_groups": {"google"},
	"github":        {"github"},
	"intercom":      {"intercom"},
}

// MayDefineGroup reports whether src may set the members of group. A
// source owns its kind's namespace (slack, google), the namespaces its
// config lists in "group_namespaces", and, unless that is a built-in
// namespace, the namespace named like the source. Without this, any push
// source could add someone to a private Slack channel's group.
func MayDefineGroup(src Source, group string) bool {
	parts := strings.SplitN(group, ":", 3)
	if len(parts) != 3 || parts[0] != "group" || parts[1] == "" || parts[2] == "" {
		return false
	}
	ns := parts[1]
	if slices.Contains(builtinNamespaces[src.Kind], ns) {
		return true
	}
	var cfg struct {
		GroupNamespaces []string `json:"group_namespaces"`
	}
	json.Unmarshal(src.Config, &cfg)
	if slices.Contains(cfg.GroupNamespaces, ns) {
		return true
	}
	for _, owned := range builtinNamespaces {
		if slices.Contains(owned, ns) {
			return false
		}
	}
	return ns == src.Name
}

// Version names a document's state as readers see it: its version hash
// (Document.VersionHash) and who may read it. It changes when either does,
// and not when only the ACL's order does, nor when the document is indexed
// anew (a new embedding model or passage format). The lookup and change
// routes both report it, so a client can compare what it holds with
// either.
func Version(versionHash string, acl []string) string {
	sorted := slices.Clone(acl)
	slices.Sort(sorted)
	sum := sha256.Sum256([]byte(versionHash + "\x1f" + strings.Join(sorted, "\x1f")))
	return hex.EncodeToString(sum[:])[:32]
}

// ParseExpiry reads when a token is to stop working: a number of days from
// now ("90d"), a date (the start of that day, UTC) or an RFC 3339 time.
// Empty is never, nil.
func ParseExpiry(s string, now time.Time) (*time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	if days, ok := strings.CutSuffix(s, "d"); ok {
		if n, err := strconv.Atoi(days); err == nil && n > 0 && n <= 36500 {
			return new(now.AddDate(0, 0, n).UTC()), nil
		}
	}
	for _, layout := range []string{time.RFC3339Nano, time.DateOnly} {
		if t, err := time.Parse(layout, s); err == nil {
			if !t.After(now) {
				return nil, fmt.Errorf("%s is in the past", s)
			}
			return new(t.UTC()), nil
		}
	}
	return nil, fmt.Errorf("%q is not a number of days (90d), a date (2027-03-31) or an RFC 3339 time", s)
}
