package conformance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/parse"
)

// Stored is a document as the sink keeps it.
type Stored struct {
	ExternalID, Title, Text, URL, Author string
	UpdatedAt                            int64
	ACL                                  []string // normalized, sorted
	hash                                 string
}

// Stats counts what applying events changed, as engine.Stats does.
type Stats struct {
	Upserted, Unchanged, Deleted, Groups, People int
}

func (s *Stats) add(o Stats) {
	s.Upserted += o.Upserted
	s.Unchanged += o.Unchanged
	s.Deleted += o.Deleted
	s.Groups += o.Groups
	s.People += o.People
}

// Sink applies connector events in memory with the semantics of
// engine.Engine.Apply and store.Store.Retain, for one tenant: documents are
// kept per source, group memberships per source and group, and a person's
// groups are gathered from every source.
type Sink struct {
	Docs   map[string]map[string]*Stored         // source -> external id -> doc
	Groups map[string]map[string]map[string]bool // source -> group -> emails
	Names  map[string]string                     // email -> display name
}

// NewSink returns an empty sink.
func NewSink() *Sink {
	return &Sink{Docs: map[string]map[string]*Stored{}, Groups: map[string]map[string]map[string]bool{}, Names: map[string]string{}}
}

// Count returns how many documents all sources hold.
func (s *Sink) Count() int {
	n := 0
	for _, docs := range s.Docs {
		n += len(docs)
	}
	return n
}

// Doc returns a stored document.
func (s *Sink) Doc(source, externalID string) *Stored {
	return s.Docs[source][externalID]
}

// SetGroup replaces a group's members for a source, as store.SetGroup does.
func (s *Sink) SetGroup(source, group string, members []string) {
	if s.Groups[source] == nil {
		s.Groups[source] = map[string]map[string]bool{}
	}
	set := map[string]bool{}
	for _, e := range members {
		if e = acl.NormalizeEmail(e); e != "" {
			set[e] = true
		}
	}
	if len(set) == 0 {
		delete(s.Groups[source], group)
		return
	}
	s.Groups[source][group] = set
}

// Principal expands a person to the tokens they hold.
func (s *Sink) Principal(email string) acl.Principal {
	p := acl.ForEmail(email)
	seen := map[string]bool{}
	for _, groups := range s.Groups {
		for g, members := range groups {
			if members[p.Email] && !seen[g] {
				seen[g] = true
				p.Tokens = append(p.Tokens, g)
			}
		}
	}
	return p
}

// Apply applies events in order for one source.
func (s *Sink) Apply(source string, events []connector.Event) (Stats, error) {
	var st Stats
	for _, ev := range events {
		switch ev := ev.(type) {
		case connector.Upsert:
			r, err := s.upsert(source, ev.Doc)
			if err != nil {
				return st, err
			}
			switch r {
			case "same":
				st.Unchanged++
			case "acl", "new":
				st.Upserted++
			}
		case connector.Delete:
			if _, ok := s.Docs[source][ev.ExternalID]; ok {
				delete(s.Docs[source], ev.ExternalID)
				st.Deleted++
			}
		case connector.Retain:
			st.Deleted += s.retain(source, ev.Keep, "", "")
		case connector.RetainRange:
			st.Deleted += s.retain(source, ev.Keep, ev.From, ev.To)
		case connector.SetACL:
			tokens := sortedACL(ev.ACL)
			if len(tokens) == 0 {
				return st, fmt.Errorf("the ACL change of %q names nobody", ev.ExternalID)
			}
			if d, ok := s.Docs[source][ev.ExternalID]; ok && !equal(d.ACL, tokens) {
				d.ACL = tokens
				st.Upserted++
			}
		case connector.Group:
			if !acl.IsGroup(ev.Group) {
				return st, fmt.Errorf("group event names %q, which is not a group token", ev.Group)
			}
			s.SetGroup(source, ev.Group, ev.Members)
			st.Groups++
		case connector.Person:
			s.Names[acl.NormalizeEmail(ev.Email)] = ev.Name
			st.People++
		default:
			return st, fmt.Errorf("unknown event %T", ev)
		}
	}
	return st, nil
}

// Text returns a document's text as the engine would keep it: the text
// normalized, or the file extracted. ok is false for an unreadable file,
// which the engine skips.
func Text(d connector.Document) (string, bool) {
	if d.Text == "" && d.File != nil {
		t, err := parse.Extract(d.File.Name, d.File.Content)
		if err != nil {
			return "", false
		}
		return t, true
	}
	return parse.Normalize(d.Text), true
}

func sortedACL(tokens []string) []string {
	out := acl.Normalize(tokens)
	sort.Strings(out)
	return out
}

func (s *Sink) upsert(source string, d connector.Document) (string, error) {
	if strings.TrimSpace(d.ExternalID) == "" {
		return "", errors.New("document has no external_id")
	}
	text, ok := Text(d)
	if !ok {
		return "skipped", nil
	}
	title := strings.TrimSpace(d.Title)
	if title == "" {
		title = d.ExternalID
	}
	h := sha256.New()
	for _, part := range []string{d.Title, text, d.URL, d.Author, strconv.FormatInt(d.UpdatedAt, 10)} {
		h.Write([]byte(part))
		h.Write([]byte{0x1f})
	}
	doc := &Stored{ExternalID: d.ExternalID, Title: title, Text: text, URL: d.URL, Author: d.Author,
		UpdatedAt: d.UpdatedAt, ACL: sortedACL(d.ACL), hash: hex.EncodeToString(h.Sum(nil))}
	if s.Docs[source] == nil {
		s.Docs[source] = map[string]*Stored{}
	}
	old, exists := s.Docs[source][d.ExternalID]
	s.Docs[source][d.ExternalID] = doc
	switch {
	case exists && old.hash == doc.hash && equal(old.ACL, doc.ACL):
		return "same", nil
	case exists && old.hash == doc.hash:
		return "acl", nil
	}
	return "new", nil
}

// retain removes the source's documents in [from, to) not in keep; an
// empty to means no upper bound. Ids compare bytewise, as under the C
// collation.
func (s *Sink) retain(source string, keep []string, from, to string) int {
	k := map[string]bool{}
	for _, id := range keep {
		k[id] = true
	}
	n := 0
	for id := range s.Docs[source] {
		if id >= from && (to == "" || id < to) && !k[id] {
			delete(s.Docs[source], id)
			n++
		}
	}
	return n
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// MaxBatches bounds one run, so a connector that never says it is done
// fails instead of hanging.
const MaxBatches = 1000

// Run drives one connector run from cursor to its last batch, checking
// every batch's events against the contract and applying them. It returns
// what changed, the cursor to save, and how many batches the run took.
func (s *Sink) Run(t testing.TB, c connector.Connector, source, cursor string) (Stats, string, int) {
	t.Helper()
	var st Stats
	for n := 1; ; n++ {
		if n > MaxBatches {
			t.Fatalf("%s: the run did not end after %d batches", source, MaxBatches)
		}
		b, err := c.NextBatch(context.Background(), cursor)
		if err != nil {
			t.Fatalf("%s: batch %d: %v", source, n, err)
		}
		CheckEvents(t, source, b.Events)
		got, err := s.Apply(source, b.Events)
		if err != nil {
			t.Fatalf("%s: applying batch %d: %v", source, n, err)
		}
		st.add(got)
		cursor = b.Cursor
		if !b.More {
			return st, cursor, n
		}
	}
}

// CheckEvents fails the test when an event breaks the contract: an upsert
// without an id or with ACL tokens that are not normalized or not of a
// known kind, a group event that names no group, or emails that are not
// normalized.
func CheckEvents(t testing.TB, source string, events []connector.Event) {
	t.Helper()
	for _, ev := range events {
		switch ev := ev.(type) {
		case connector.Upsert:
			d := ev.Doc
			if strings.TrimSpace(d.ExternalID) == "" {
				t.Errorf("%s: an upsert has no external id: %+v", source, d)
			}
			if err := CheckACL(d.ACL); err != nil {
				t.Errorf("%s: document %q: %v", source, d.ExternalID, err)
			}
		case connector.SetACL:
			if strings.TrimSpace(ev.ExternalID) == "" {
				t.Errorf("%s: an ACL change has no external id", source)
			}
			if err := CheckACL(ev.ACL); err != nil {
				t.Errorf("%s: ACL change of %q: %v", source, ev.ExternalID, err)
			}
		case connector.Group:
			if !acl.IsGroup(ev.Group) || len(strings.SplitN(ev.Group, ":", 3)) < 3 {
				t.Errorf("%s: group event names %q, which is not a group:<namespace>:<id> token", source, ev.Group)
			}
			for _, m := range ev.Members {
				if m != acl.NormalizeEmail(m) || !strings.Contains(m, "@") {
					t.Errorf("%s: group %s: member %q is not a normalized email", source, ev.Group, m)
				}
			}
		case connector.Person:
			if ev.Email != acl.NormalizeEmail(ev.Email) || !strings.Contains(ev.Email, "@") {
				t.Errorf("%s: person %q is not a normalized email", source, ev.Email)
			}
		case connector.RetainRange:
			if ev.To != "" && ev.To <= ev.From {
				t.Errorf("%s: retain range [%q, %q) is empty", source, ev.From, ev.To)
			}
		}
	}
}

// CheckACL reports why a document's ACL breaks the contract: it must name
// someone, be normalized (acl.Normalize leaves it as it is), and hold only
// public, user:<email>, domain:<domain> and group:<namespace>:<id> tokens.
func CheckACL(tokens []string) error {
	if len(tokens) == 0 {
		return errors.New("empty ACL: nobody could read it")
	}
	if !equal(tokens, acl.Normalize(tokens)) {
		return fmt.Errorf("ACL %q is not normalized (want %q)", tokens, acl.Normalize(tokens))
	}
	for _, tok := range tokens {
		switch {
		case tok == acl.Public:
		case strings.HasPrefix(tok, "user:") && strings.Contains(tok, "@"):
		case strings.HasPrefix(tok, "domain:") && len(tok) > len("domain:") && !strings.Contains(tok, "@"):
		case acl.IsGroup(tok) && len(strings.SplitN(tok, ":", 3)) == 3 && !strings.HasSuffix(tok, ":"):
		default:
			return fmt.Errorf("ACL token %q is not public, user:<email>, domain:<domain> or group:<namespace>:<id>", tok)
		}
	}
	return nil
}

// snapshot is a sink's state for comparison: documents and groups.
type snapshot struct {
	docs   map[string]map[string]Stored
	groups map[string]map[string][]string
}

func (s *Sink) snapshot() snapshot {
	out := snapshot{docs: map[string]map[string]Stored{}, groups: map[string]map[string][]string{}}
	for src, docs := range s.Docs {
		if len(docs) == 0 {
			continue
		}
		out.docs[src] = map[string]Stored{}
		for id, d := range docs {
			c := *d
			c.hash = ""
			out.docs[src][id] = c
		}
	}
	for src, groups := range s.Groups {
		if len(groups) == 0 {
			continue
		}
		out.groups[src] = map[string][]string{}
		for g, members := range groups {
			var list []string
			for m := range members {
				list = append(list, m)
			}
			sort.Strings(list)
			out.groups[src][g] = list
		}
	}
	return out
}

// diff describes how two snapshots differ, or returns "".
func diff(want, got snapshot) string {
	var out []string
	for src, docs := range want.docs {
		for id, w := range docs {
			g, ok := got.docs[src][id]
			switch {
			case !ok:
				out = append(out, fmt.Sprintf("%s/%s missing", src, id))
			case !equalStored(w, g):
				out = append(out, fmt.Sprintf("%s/%s differs:\n  want %+v\n  got  %+v", src, id, w, g))
			}
		}
	}
	for src, docs := range got.docs {
		for id := range docs {
			if _, ok := want.docs[src][id]; !ok {
				out = append(out, fmt.Sprintf("%s/%s should not be there", src, id))
			}
		}
	}
	for src, groups := range want.groups {
		for g, w := range groups {
			if !equal(w, got.groups[src][g]) {
				out = append(out, fmt.Sprintf("%s group %s: want %v, got %v", src, g, w, got.groups[src][g]))
			}
		}
	}
	for src, groups := range got.groups {
		for g, members := range groups {
			if _, ok := want.groups[src][g]; !ok {
				out = append(out, fmt.Sprintf("%s group %s should not be there (members %v)", src, g, members))
			}
		}
	}
	sort.Strings(out)
	return strings.Join(out, "\n")
}

func equalStored(a, b Stored) bool {
	return a.ExternalID == b.ExternalID && a.Title == b.Title && a.Text == b.Text && a.URL == b.URL &&
		a.Author == b.Author && a.UpdatedAt == b.UpdatedAt && equal(a.ACL, b.ACL)
}
