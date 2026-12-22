package google

import (
	"net/http"
	"sort"
	"testing"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

const owner = "admin@acme.com"

// The model as Google Workspace: documents are Google Docs owned by an
// admin who is not crawled, shared with the domain, with people, or with a
// group; teams are Google Groups. As in Drive, only the owner may read a
// file's permissions, so the connector has to read them as the owner.
func modelWorld(m *conformance.Model) *gWorld {
	w := &gWorld{Admin: owner, OwnerOnlyPerms: true, Seq: m.Seq + 1, Members: map[string][]gMember{}}
	keys := make([]string, 0, len(m.Docs))
	for k := range m.Docs {
		keys = append(keys, k)
	}
	// Sorted, so pages stay put between requests.
	sort.Strings(keys)
	for _, k := range keys {
		d := m.Docs[k]
		perms := []map[string]any{perm("user", owner)}
		switch d.Audience.Kind {
		case conformance.Everyone:
			perms = append(perms, perm("domain", conformance.Domain))
		case conformance.Named:
			for _, p := range d.Audience.People {
				perms = append(perms, perm("user", p))
			}
		default:
			perms = append(perms, perm("group", d.Audience.Team+"@"+conformance.Domain))
		}
		w.Files = append(w.Files, &gFile{
			ID: "f_" + d.Key, Name: d.Title, Mime: "application/vnd.google-apps.document", Owner: owner,
			VisibleTo: m.AudienceOf(d.Audience), Perms: perms, Content: []byte(d.Title + "\n\n" + d.Body),
		})
	}
	for _, e := range m.Log {
		w.Changes = append(w.Changes, gChange{Seq: e.Seq, FileID: "f_" + e.Key})
	}
	teams := make([]string, 0, len(m.Teams))
	for team := range m.Teams {
		teams = append(teams, team)
	}
	sort.Strings(teams)
	for _, team := range teams {
		members := m.Teams[team]
		g := team + "@" + conformance.Domain
		w.Groups = append(w.Groups, g)
		for _, p := range members {
			w.Members[g] = append(w.Members[g], gMember{Email: p, Type: "USER", Status: "ACTIVE"})
		}
	}
	return w
}

func TestConformance(t *testing.T) { testConformance(t, map[string]any{}) }

// The scenario holds with a Drive prune on every run, permissions refreshed
// from slim listings and Retain at the end of each.
func TestConformancePruningEveryRun(t *testing.T) {
	testConformance(t, map[string]any{"prune_hours": 0})
}

func testConformance(t *testing.T, drive map[string]any) {
	drive["users"] = conformance.People
	var fake *fakeGoogle
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			fake = newFakeGoogle(t, func() *gWorld {
				m.Lock()
				defer m.Unlock()
				return modelWorld(m)
			})
			return []connector.Connector{fake.groups(t, map[string]any{"admin": owner}), fake.drive(t, drive)}
		},
		// The one user the document is shared with can't be read as.
		Break: func(d *conformance.Doc) {
			fake.refuse = func(who string, _ *http.Request) string {
				if who == d.Audience.People[0] {
					return "domainPolicy"
				}
				return ""
			}
		},
	})
}
