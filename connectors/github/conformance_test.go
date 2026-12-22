package github

import (
	"net/http"
	"sort"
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

// The model as a GitHub organization: each document is an issue in a
// repository of its own. A document shared with everyone is in a public
// repository; one shared with people or a team in a private repository
// whose collaborators are those people (GitHub lists team members among a
// repository's collaborators). Every other document's text sits in a
// comment, not the issue body. Dave keeps his email private, so the source
// config maps his login.
func modelWorld(m *conformance.Model, base int64) *world {
	w := &world{Owner: "acme", Org: true}
	for _, p := range conformance.People {
		u := fakeUser{Login: login(p), Name: strings.ToUpper(login(p)[:1]) + login(p)[1:]}
		if p != conformance.Dave {
			// GitHub keeps emails as typed; the connector lowercases them.
			u.Email = strings.ToUpper(p[:1]) + p[1:]
		}
		w.Users = append(w.Users, u)
		w.Members = append(w.Members, u.Login)
	}
	keys := make([]string, 0, len(m.Docs))
	for k := range m.Docs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		d := m.Docs[k]
		rp := fakeRepo{Name: "doc-" + k, Visibility: "public"}
		if d.Audience.Kind != conformance.Everyone {
			rp.Visibility = "private"
			for _, p := range m.AudienceOf(d.Audience) {
				rp.Collaborators = append(rp.Collaborators, login(p))
			}
		}
		is := fakeIssue{Number: 1, Title: d.Title, User: "alice", State: "open",
			Created: base + int64(d.Created), Updated: base + int64(d.Updated), PR: d.Created%3 == 0}
		if d.Created%2 == 0 {
			is.Comments = []fakeComment{{User: "bob", Body: d.Body, Created: base + int64(d.Updated)}}
		} else {
			is.Body = d.Body
		}
		rp.Issues = []fakeIssue{is}
		w.Repos = append(w.Repos, rp)
	}
	return w
}

func TestConformance(t *testing.T) {
	// Updates happen now, as on GitHub, where an edit's update time is
	// the server's clock.
	base := time.Now().Unix()
	var fake *fakeGitHub
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			fake = newFake(t, func() *world {
				m.Lock()
				defer m.Unlock()
				return modelWorld(m, base)
			})
			return []connector.Connector{fake.connector(t, map[string]any{"emails": map[string]string{"dave": conformance.Dave}})}
		},
		Break: func(d *conformance.Doc) {
			fake.failList = func(r *http.Request) int {
				if strings.Contains(r.URL.Path, "/doc-"+d.Key+"/") {
					return http.StatusUnprocessableEntity
				}
				return 0
			}
		},
	})
}
