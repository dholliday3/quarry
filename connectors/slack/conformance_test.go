package slack

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

func userID(email string) string {
	name, _, _ := strings.Cut(email, "@")
	return "U_" + strings.ToUpper(name)
}

// The model as a Slack workspace: documents shared with everyone are
// threads in a public channel; those shared with people or a team are
// threads in a private channel whose members are those people or that team.
func modelWorld(m *conformance.Model, base int64) *world {
	w := &world{TeamID: "T1", URL: "https://acme.slack.com/", Messages: map[string][]fakeMsg{}}
	for _, p := range conformance.People {
		name, _, _ := strings.Cut(p, "@")
		// Slack keeps emails as typed; the connector lowercases them.
		w.Users = append(w.Users, fakeUser{ID: userID(p), Name: name, Email: strings.ToUpper(name[:1]) + p[1:], RealName: name})
	}
	all := fakeChannel{ID: "C_ALL", Name: "all", Member: true}
	for _, p := range conformance.People {
		all.Members = append(all.Members, userID(p))
	}
	channels := map[string]*fakeChannel{"C_ALL": &all}
	order := []string{"C_ALL"}
	keys := make([]string, 0, len(m.Docs))
	for k := range m.Docs {
		keys = append(keys, k)
	}
	// Sorted, so pages stay put between requests.
	sort.Strings(keys)
	for _, k := range keys {
		d := m.Docs[k]
		id := "C_ALL"
		switch d.Audience.Kind {
		case conformance.Named:
			id = "G_" + strings.ToUpper(d.Key)
		case conformance.Team:
			id = "G_TEAM_" + strings.ToUpper(d.Audience.Team)
		}
		if _, ok := channels[id]; !ok {
			ch := &fakeChannel{ID: id, Name: strings.ToLower(id), Private: true, Member: true}
			for _, p := range m.AudienceOf(d.Audience) {
				ch.Members = append(ch.Members, userID(p))
			}
			channels[id] = ch
			order = append(order, id)
		}
		w.Messages[id] = append(w.Messages[id], fakeMsg{
			TS: fmt.Sprintf("%d.000100", base+int64(d.Created)), User: userID(conformance.Alice), Text: d.Body,
		})
	}
	for _, id := range order {
		w.Channels = append(w.Channels, *channels[id])
	}
	return w
}

func TestConformance(t *testing.T) {
	base := time.Now().Unix() - 3600
	var fake *fakeSlack
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			fake = newFake(t, func() *world {
				m.Lock()
				defer m.Unlock()
				return modelWorld(m, base)
			})
			return []connector.Connector{fake.connector(t, nil)}
		},
		Break: func(d *conformance.Doc) {
			fake.failHistory = func(r *http.Request) string {
				if r.FormValue("channel") == "G_"+strings.ToUpper(d.Key) {
					return "not_in_channel"
				}
				return ""
			}
		},
	})
}
