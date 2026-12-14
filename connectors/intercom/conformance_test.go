package intercom

import (
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

func login(email string) string {
	name, _, _ := strings.Cut(email, "@")
	return name
}

// The model as an Intercom workspace with conversations assigned by team:
// a document for everyone is a published article; one for a team is a
// conversation assigned to that team; one for named people is a
// conversation assigned to a team of just those people. Every other
// conversation's text is in a reply rather than the customer's message.
func modelWorld(m *conformance.Model, base int64) *world {
	w := &world{App: "Ab12cd"}
	ids := map[string]int{}
	for i, p := range conformance.People {
		ids[p] = i + 1
		w.Admins = append(w.Admins, fakeAdmin{ID: i + 1, Name: strings.ToUpper(login(p)[:1]) + login(p)[1:], Email: strings.ToUpper(p[:1]) + p[1:]})
	}
	teamID := map[string]int{}
	addTeam := func(name string, members []string) int {
		if id, ok := teamID[name]; ok {
			return id
		}
		// Intercom's team ids are stable; derive them from the name.
		h := fnv.New32a()
		h.Write([]byte(name))
		t := fakeTeam{ID: 100 + int(h.Sum32()%1000000), Name: name}
		for _, p := range members {
			t.Admins = append(t.Admins, ids[p])
		}
		sort.Ints(t.Admins)
		w.Teams = append(w.Teams, t)
		teamID[name] = t.ID
		return t.ID
	}
	teams := make([]string, 0, len(m.Teams))
	for t := range m.Teams {
		teams = append(teams, t)
	}
	sort.Strings(teams)
	for _, t := range teams {
		addTeam(t, m.Teams[t])
	}
	keys := make([]string, 0, len(m.Docs))
	for k := range m.Docs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		d := m.Docs[k]
		if d.Audience.Kind == conformance.Everyone {
			w.Articles = append(w.Articles, fakeArticle{ID: "a-" + k, Title: d.Title, Body: "<p>" + d.Body + "</p>", State: "published",
				Author: 1, Updated: base + int64(d.Updated)})
			continue
		}
		var tid int
		if d.Audience.Kind == conformance.Named {
			tid = addTeam("doc-"+k+"-"+strings.Join(d.Audience.People, ","), d.Audience.People)
		} else {
			tid = teamID[d.Audience.Team]
		}
		c := fakeConv{ID: strconv.Itoa(1000 + int(d.Created)), Created: base + int64(d.Created), Updated: base + int64(d.Updated),
			Subject: d.Title, Customer: "Zoe", TeamID: tid, State: "open"}
		if d.Created%2 == 0 {
			c.Body = "Hello, a question."
			c.Parts = []fakePart{{Type: "comment", Body: d.Body, Created: c.Updated, Author: "Bob"}}
		} else {
			c.Body = d.Body
		}
		w.Convs = append(w.Convs, c)
	}
	return w
}

func TestConformance(t *testing.T) {
	base := time.Now().Unix()
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			fake := newFake(t, func() *world {
				m.Lock()
				defer m.Unlock()
				return modelWorld(m, base)
			})
			return []connector.Connector{fake.connector(t, map[string]any{"conversation_access": "assigned", "reconcile_hours": 0})}
		},
	})
}
