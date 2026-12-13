package conformance

import (
	"sync"
)

// The people of the scenario's workspace, all at Domain.
const (
	Domain = "acme.com"
	Alice  = "alice@acme.com"
	Bob    = "bob@acme.com"
	Carol  = "carol@acme.com"
	Dave   = "dave@acme.com"
)

// People is everyone in the workspace, in a fixed order.
var People = []string{Alice, Bob, Carol, Dave}

// AudienceKind says who may open a document, in the source system's terms.
type AudienceKind int

const (
	// Everyone in the workspace.
	Everyone AudienceKind = iota
	// Named people, one by one.
	Named
	// The members of a team (a group, a channel, a mailing list).
	Team
)

// Audience is who may open a document.
type Audience struct {
	Kind   AudienceKind
	People []string // Named
	Team   string   // Team
}

// ToEveryone, ToPeople and ToTeam build audiences.
func ToEveryone() Audience               { return Audience{Kind: Everyone} }
func ToPeople(people ...string) Audience { return Audience{Kind: Named, People: people} }
func ToTeam(team string) Audience        { return Audience{Kind: Team, Team: team} }

// Doc is one document of the model.
type Doc struct {
	Key, Title, Body string
	Audience         Audience
	// Created is the model's sequence when the document was added, for
	// systems that key documents by time.
	Created uint64
	// Updated is the sequence at the document's last change.
	Updated uint64
}

// Model is the source system every case serves: documents with an
// audience, and teams. The scenario changes it between syncs; each case's
// fake shows it in its own system's terms. Fakes that read it from another
// goroutine hold the lock.
type Model struct {
	sync.Mutex
	Docs  map[string]*Doc
	Teams map[string][]string
	// Seq is bumped on every change.
	Seq uint64
	// Log holds (sequence, document key) for every change to a document,
	// deletions included.
	Log []LogEntry
}

// LogEntry is one change to a document.
type LogEntry struct {
	Seq uint64
	Key string
}

// NewModel returns an empty model.
func NewModel() *Model {
	return &Model{Docs: map[string]*Doc{}, Teams: map[string][]string{}}
}

func (m *Model) tick(key string) uint64 {
	m.Seq++
	if key != "" {
		m.Log = append(m.Log, LogEntry{m.Seq, key})
	}
	return m.Seq
}

// Add adds a document.
func (m *Model) Add(key, title, body string, a Audience) {
	seq := m.tick(key)
	m.Docs[key] = &Doc{Key: key, Title: title, Body: body, Audience: a, Created: seq, Updated: seq}
}

// Edit replaces a document's body.
func (m *Model) Edit(key, body string) {
	seq := m.tick(key)
	d := m.Docs[key]
	d.Body, d.Updated = body, seq
}

// Share replaces a document's audience.
func (m *Model) Share(key string, a Audience) {
	seq := m.tick(key)
	d := m.Docs[key]
	d.Audience, d.Updated = a, seq
}

// Remove deletes a document.
func (m *Model) Remove(key string) {
	m.tick(key)
	delete(m.Docs, key)
}

// SetTeam replaces a team's members.
func (m *Model) SetTeam(team string, members ...string) {
	m.tick("")
	m.Teams[team] = append([]string(nil), members...)
}

// AudienceOf lists the people who can open a document with this audience.
func (m *Model) AudienceOf(a Audience) []string {
	switch a.Kind {
	case Everyone:
		return append([]string(nil), People...)
	case Named:
		return append([]string(nil), a.People...)
	default:
		return append([]string(nil), m.Teams[a.Team]...)
	}
}

// CanOpen reports whether a person may open a document.
func (m *Model) CanOpen(d *Doc, person string) bool {
	for _, p := range m.AudienceOf(d.Audience) {
		if p == person {
			return true
		}
	}
	return false
}

// ChangedSince lists the keys of documents changed after seq, deletions
// included, in order of first change.
func (m *Model) ChangedSince(seq uint64) []string {
	var keys []string
	seen := map[string]bool{}
	for _, e := range m.Log {
		if e.Seq > seq && !seen[e.Key] {
			seen[e.Key] = true
			keys = append(keys, e.Key)
		}
	}
	return keys
}
