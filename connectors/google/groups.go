package google

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	admin "google.golang.org/api/admin/directory/v1"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
)

// GroupsKind is the source kind of Groups.
const GroupsKind = "google_groups"

// Groups is an identity source: it reports each Google group's members
// (nested groups expanded by Google; active users only), so
// group:google:<group email> tokens on Drive files resolve to people. A
// group that no longer exists is reported with no members.
//
// Every run reads every group in full: every run is a prune. A listing that
// fails anywhere (the groups, or one group's members, on any page) fails
// the run with nothing applied, so no membership is emptied or cut short
// because it could not be read.
//
// Config, besides the shared keys:
//
//	{"admin": "admin@acme.com", "customer": "my_customer"}
//
// admin is the account the Directory API is read as; customer defaults to
// my_customer. It needs a service account.
type Groups struct {
	auth     *auth
	admin    string
	customer string
}

type groupsConfig struct {
	authConfig
	Admin    string `json:"admin"`
	Customer string `json:"customer"`
}

// NewGroups is the google_groups Factory.
func NewGroups(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg groupsConfig
	if err := env.DecodeConfig(config, &cfg); err != nil {
		return nil, fmt.Errorf("google_groups source config: %w", err)
	}
	a, err := newAuth(cfg.authConfig, env, GroupsScope)
	if err != nil {
		return nil, fmt.Errorf("google_groups source config: %w", err)
	}
	if !a.impersonates() {
		return nil, errors.New("google_groups source config: needs a service_account with domain-wide delegation")
	}
	if acl.NormalizeEmail(cfg.Admin) == "" {
		return nil, errors.New("google_groups source config: admin, the account to read the directory as, is required")
	}
	if cfg.Customer == "" {
		cfg.Customer = "my_customer"
	}
	return &Groups{auth: a, admin: acl.NormalizeEmail(cfg.Admin), customer: cfg.Customer}, nil
}

type groupsCursor struct {
	// Groups are the tokens reported by the last run, so a deleted group is
	// emptied.
	Groups []string `json:"groups,omitempty"`
	// Prune records the last run, which read every group in full.
	Prune connector.PruneState `json:"prune"`
}

// NextBatch reports every group's full membership in one batch.
func (g *Groups) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	var st groupsCursor
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			g.auth.log.Warn("ignoring an unreadable google_groups cursor", "error", err)
		}
	}
	srv, err := admin.NewService(ctx, g.auth.options("/", g.auth.client(g.admin, GroupsScope))...)
	if err != nil {
		return connector.Batch{}, err
	}
	// The group's address as the directory spells it, by its token.
	var emails []string
	key := map[string]string{}
	err = srv.Groups.List().Customer(g.customer).MaxResults(200).Fields("nextPageToken,groups(email)").
		Pages(ctx, func(p *admin.Groups) error {
			for _, gr := range p.Groups {
				if e := acl.NormalizeEmail(gr.Email); e != "" {
					emails = append(emails, e)
					key[e] = gr.Email
				}
			}
			return nil
		})
	if err != nil {
		return connector.Batch{}, fmt.Errorf("directory groups.list: %w", err)
	}
	sort.Strings(emails)
	var events []connector.Event
	now := map[string]bool{}
	var tokens []string
	for _, email := range emails {
		token := acl.Group("google", email)
		if now[token] {
			continue
		}
		now[token] = true
		tokens = append(tokens, token)
		set := map[string]bool{}
		err := srv.Members.List(key[email]).IncludeDerivedMembership(true).MaxResults(200).
			Fields("nextPageToken,members(email,type,status)").
			Pages(ctx, func(p *admin.Members) error {
				for _, m := range p.Members {
					if m.Type == "USER" && (m.Status == "" || m.Status == "ACTIVE") {
						if e := acl.NormalizeEmail(m.Email); e != "" {
							set[e] = true
						}
					}
				}
				return nil
			})
		if err != nil {
			return connector.Batch{}, fmt.Errorf("directory members.list %s: %w", email, err)
		}
		members := make([]string, 0, len(set))
		for e := range set {
			members = append(members, e)
		}
		sort.Strings(members)
		events = append(events, connector.Group{Group: token, Members: members})
	}
	for _, token := range st.Groups {
		if !now[token] && strings.HasPrefix(token, "group:google:") {
			events = append(events, connector.Group{Group: token})
		}
	}
	next := groupsCursor{Groups: tokens, Prune: st.Prune}
	next.Prune.Finish(time.Now(), nil)
	out, err := json.Marshal(next)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(out)}, nil
}
