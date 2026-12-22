package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// Lookup and change log limits. A uri is a document's url (or id), which
// has no length limit of its own: lookup takes uris up to 64 KiB, and its
// body up to lookupMaxBody (or the server's limit, if larger), so 100 of
// them fit with room for JSON's escapes.
const (
	maxLookupURIs     = 100
	maxLookupURIBytes = 64 << 10
	lookupMaxBody     = 16 << 20
	defaultChanges    = 500
	maxChanges        = 500
)

// DefaultChangesKeepDays is how long the change log is kept unless
// Deps.ChangesKeepDays says otherwise.
const DefaultChangesKeepDays = 30

// changesPruneEvery is how often the change log drops entries past their
// time.
const changesPruneEvery = time.Hour

// pruneChanges deletes change log entries older than keep, now and every
// period, until the server closes. Every server does it; the deletes
// agree, so they need no coordination.
func (s *server) pruneChanges(keep, every time.Duration) {
	defer s.work.done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		ctx, cancel := context.WithTimeout(s.ctx, time.Minute)
		n, err := s.Engine.Store.PruneChanges(ctx, time.Now().Add(-keep))
		cancel()
		switch {
		case err != nil && s.ctx.Err() == nil:
			s.Log.Warn("pruning the change log failed", "error", err)
		case n > 0:
			s.Log.Debug("pruned the change log", "entries", n)
		}
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
		}
	}
}

// lookupEntry is one uri's answer: found with the document's ACL and
// version, or not found, which is also the answer for a document the
// caller may not read, so the two cannot be told apart.
type lookupEntry struct {
	URI       string   `json:"uri"`
	Found     bool     `json:"found"`
	ACL       []string `json:"acl,omitempty"`
	Version   string   `json:"version,omitempty"`
	UpdatedAt int64    `json:"updated_at,omitempty"`
}

// lookup is POST /v1/lookup {"uris": [...]}: for each uri, in order, the
// first document matching it (by url, then by id) that the caller's person
// may read in the token's scope. It answers with ACLs, which a reader is
// never shown (see documentView), so it takes an admin or service token:
// the service checking on its people's behalf, not the people themselves.
func (s *server) lookup(w http.ResponseWriter, r *http.Request, c *caller) error {
	var body struct {
		URIs []string `json:"uris"`
	}
	if err := decode(r, &body, true); err != nil {
		return err
	}
	if len(body.URIs) == 0 || len(body.URIs) > maxLookupURIs {
		return badRequest("uris takes 1 to %d values", maxLookupURIs)
	}
	// An empty or overlong uri, or one holding a NUL, cannot match a document: it is answered not
	// found in its place, rather than failing the others.
	var uris []string
	for _, u := range body.URIs {
		if u != "" && len(u) <= maxLookupURIBytes && !hasNUL(u) {
			uris = append(uris, u)
		}
	}
	// One read whatever the caller may see, so the time taken says
	// nothing about documents they may not read.
	matches := map[string][]model.Document{}
	if len(uris) > 0 {
		var err error
		if matches, err = s.Engine.Store.LookupURIs(r.Context(), c.tenant, uris); err != nil {
			return err
		}
	}
	out := make([]lookupEntry, len(body.URIs))
	for i, uri := range body.URIs {
		out[i] = lookupEntry{URI: uri}
		for _, d := range matches[uri] {
			if c.principal.CanSee(d.ACL) && c.principal.InScope(d.SourceID) {
				out[i] = lookupEntry{URI: uri, Found: true, ACL: d.ACL, Version: model.Version(d.VersionHash, d.ACL), UpdatedAt: d.UpdatedAt}
				break
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"documents": out})
	return nil
}

// changeEntry is one change: a document written or given a new ACL, with
// its version, or removed.
type changeEntry struct {
	URI       string `json:"uri"`
	Version   string `json:"version,omitempty"`
	Removed   bool   `json:"removed,omitempty"`
	UpdatedAt int64  `json:"updated_at"`
}

// changes is GET /v1/changes?cursor=&limit=: document changes after the
// cursor, oldest first, in the token's scope. It names every document, so
// it takes an admin or service token and acts for nobody.
func (s *server) changes(w http.ResponseWriter, r *http.Request, c *caller) error {
	q := r.URL.Query()
	limit := defaultChanges
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxChanges {
			return badRequest("limit must be a whole number from 1 to %d", maxChanges)
		}
		limit = n
	}
	after, err := store.ParseChangeCursor(q.Get("cursor"))
	if errors.Is(err, store.ErrBadCursor) {
		return badRequest("cursor is not one this route gave")
	}
	if err == nil {
		var page store.ChangePage
		if page, err = s.Engine.Store.Changes(r.Context(), c.tenant, after, limit, c.principal.Sources); err == nil {
			return writeChanges(w, page)
		}
	}
	if errors.Is(err, store.ErrCursorExpired) {
		return errCursorExpired
	}
	return err
}

// errCursorExpired answers a cursor the change log can no longer read on
// from (see store.ErrCursorExpired).
var errCursorExpired = newError(http.StatusGone, "cursor_expired",
	"the change log no longer holds everything after this cursor (entries past changes.keep_days were deleted, "+
		"or the database was restored or moved); start again without a cursor, and check what you hold against POST /v1/lookup")

// writeChanges answers a page of the change log.
func writeChanges(w http.ResponseWriter, page store.ChangePage) error {
	out := make([]changeEntry, len(page.Changes))
	for i, ch := range page.Changes {
		out[i] = changeEntry{URI: ch.URI, Removed: ch.Removed, UpdatedAt: ch.At}
		if !ch.Removed {
			out[i].Version = ch.Version()
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"changes": out, "cursor": page.Next.String(), "more": page.More})
	return nil
}

// myACL is GET /v1/me/acl: the ACL tokens the caller's person holds, the
// list search filters with, sorted. A token limited to some sources sees
// the person's groups that some document of those sources is shared with:
// the groups search and lookup grant it access through, whichever source
// set their members (often an identity source, such as google_groups for
// Drive's documents, outside the scope). Groups no document in its scope
// names are outside what it may read.
func (s *server) myACL(w http.ResponseWriter, r *http.Request, c *caller) error {
	tokens := slices.Clone(c.principal.Tokens)
	if scope := c.principal.Sources; len(scope) > 0 && c.principal.Email != "" {
		var groups []string
		for _, t := range tokens {
			if acl.IsGroup(t) {
				groups = append(groups, t)
			}
		}
		tokens = slices.DeleteFunc(tokens, acl.IsGroup)
		if len(groups) > 0 {
			granted, err := s.Engine.Store.GroupsGrantedIn(r.Context(), c.tenant, groups, scope)
			if err != nil {
				return err
			}
			tokens = append(tokens, granted...)
		}
	}
	slices.Sort(tokens)
	writeJSON(w, http.StatusOK, map[string]any{"tokens": slices.Compact(tokens)})
	return nil
}
