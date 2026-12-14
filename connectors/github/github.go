// Package github indexes GitHub issues and pull requests, with comments,
// from one owner's repositories, through the official go-github SDK.
//
// Ported in spirit from Onyx's GitHub connector (MIT, Copyright (c) 2023-present
// DanswerAI, Inc.; backend/onyx/connectors/github): what it indexes, its
// paging and rate-limit handling. Permissions are Quarry's own; Onyx's
// permission sync is in its enterprise edition and was not used.
//
// Each issue or pull request is one document, its body then its comments,
// with external id "<owner>/<repo>#<number>". Permissions follow the
// repository: a public repository is open to the workspace (public); an
// internal one to the organization's members (group:github:org:<host>/<owner>);
// a private one to the people who can read it, its collaborators directly,
// through a team or as organization owners
// (group:github:repo:<host>/<owner>/<repo>). People are matched by email:
// the emails map in the config first, then the public email on their GitHub
// profile. Someone with neither cannot be matched and sees only public
// documents; the run logs how many.
//
// Config:
//
//	{"token": "secret:github_token", "owner": "acme", "repos": ["api", "web"],
//	 "include_issues": true, "include_prs": true, "include_comments": true,
//	 "emails": {"octocat": "octo@acme.com"}, "reconcile_hours": 6,
//	 "api_url": "https://github.example.com/api/v3/"}
//
// repos limits the run to those repositories (names without the owner);
// empty means every repository the token can read under owner. api_url is
// for GitHub Enterprise Server and needs custom endpoints allowed.
//
// A run is one batch for the repositories and their memberships, then one
// batch per page of issues. Normal runs read only what changed since the
// last run (by updated time, per repository). Every reconcile_hours (6 by
// default; 0 means every run) a run lists every issue and ends each
// repository with RetainRange, so deleted or transferred issues are
// removed; repositories that are gone or out of scope are removed on every
// run. A repository whose visibility changed is read again in full, so every
// document carries the new ACL.
//
// The token needs read access to the repositories' issues and pull requests
// (metadata, issues and pull requests on a fine-grained token, or repo on a
// classic one). Listing collaborators of private repositories needs push
// access; without it a private repository's documents are visible to no one,
// and the run logs a warning.
package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	gh "github.com/google/go-github/v90/github"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
)

// Kind is the source kind this package registers.
const Kind = "github"

// DefaultAPI is GitHub's REST API base.
const DefaultAPI = "https://api.github.com/"

// Config is a github source's config.
type Config struct {
	Token           string            `json:"token"`
	Owner           string            `json:"owner"`
	Repos           []string          `json:"repos"`
	IncludeIssues   *bool             `json:"include_issues"`
	IncludePRs      *bool             `json:"include_prs"`
	IncludeComments *bool             `json:"include_comments"`
	Emails          map[string]string `json:"emails"`
	ReconcileHours  *int              `json:"reconcile_hours"`
	APIURL          string            `json:"api_url"`
}

// Connector reads one owner's repositories.
type Connector struct {
	owner                    string
	repos                    map[string]bool // lowercased names; empty means all
	issues, prs, comments    bool
	emails                   map[string]string
	reconcile                time.Duration
	host                     string
	api                      *gh.Client
	log                      *slog.Logger
	now                      func() time.Time
	sleep                    func(context.Context, time.Duration) error
	perPage                  int
	mu                       sync.Mutex
	profiles                 map[string]profile // login -> profile, cached
	profilesAt               time.Time
	ownerIsOrg, ownerChecked bool
}

type profile struct{ email, name string }

const (
	defaultPerPage = 100
	// maxComments caps the comments read per issue.
	maxComments = 500
	// maxWait is the longest the connector waits for a rate limit to reset;
	// a longer wait fails the run, which is retried later.
	maxWait = 15 * time.Minute
	// profileTTL is how long looked-up emails are kept.
	profileTTL = 24 * time.Hour
)

// New is the github Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := json.Unmarshal(config, &cfg); err != nil {
		return nil, fmt.Errorf("github source config: %w", err)
	}
	cfg.Owner = strings.TrimSpace(cfg.Owner)
	if strings.TrimSpace(cfg.Token) == "" || cfg.Owner == "" {
		return nil, errors.New("github source config: token and owner are required")
	}
	if strings.ContainsAny(cfg.Owner, "/ ") {
		return nil, errors.New("github source config: owner is a user or organization name, such as acme")
	}
	c := &Connector{owner: cfg.Owner, repos: map[string]bool{}, issues: true, prs: true, comments: true,
		emails: map[string]string{}, reconcile: 6 * time.Hour, log: env.Log, now: time.Now, sleep: sleepCtx, perPage: defaultPerPage,
		profiles: map[string]profile{}}
	for _, r := range cfg.Repos {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		if strings.Contains(r, "/") {
			return nil, fmt.Errorf("github source config: repos are names without the owner, such as api, not %q", r)
		}
		c.repos[strings.ToLower(r)] = true
	}
	if cfg.IncludeIssues != nil {
		c.issues = *cfg.IncludeIssues
	}
	if cfg.IncludePRs != nil {
		c.prs = *cfg.IncludePRs
	}
	if cfg.IncludeComments != nil {
		c.comments = *cfg.IncludeComments
	}
	if !c.issues && !c.prs {
		return nil, errors.New("github source config: include_issues and include_prs are both off")
	}
	for login, email := range cfg.Emails {
		if !strings.Contains(email, "@") {
			return nil, fmt.Errorf("github source config: emails[%q] is not an email address", login)
		}
		c.emails[strings.ToLower(login)] = acl.NormalizeEmail(email)
	}
	if cfg.ReconcileHours != nil {
		if *cfg.ReconcileHours < 0 {
			return nil, errors.New("github source config: reconcile_hours must be 0 or more")
		}
		c.reconcile = time.Duration(*cfg.ReconcileHours) * time.Hour
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	base := cfg.APIURL
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	base, err := env.Endpoint(base, DefaultAPI)
	if err != nil {
		return nil, fmt.Errorf("github source config: %w", err)
	}
	httpClient := env.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	opts := []gh.ClientOptionsFunc{gh.WithHTTPClient(httpClient), gh.WithAuthToken(cfg.Token)}
	c.host = "github.com"
	if base != DefaultAPI {
		opts = append(opts, gh.WithEnterpriseURLs(base, base))
		c.host = hostOf(base)
	}
	if c.api, err = gh.NewClient(opts...); err != nil {
		return nil, fmt.Errorf("github source config: %w", err)
	}
	return c, nil
}

func hostOf(u string) string {
	u = strings.TrimPrefix(strings.TrimPrefix(u, "https://"), "http://")
	host, _, _ := strings.Cut(u, "/")
	return strings.ToLower(host)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// RepoGroup is the token of the people who can read a private repository.
func RepoGroup(host, owner, repo string) string {
	return acl.Group("github", "repo:"+strings.ToLower(host+"/"+owner+"/"+repo))
}

// OrgGroup is the token of an organization's members.
func OrgGroup(host, org string) string {
	return acl.Group("github", "org:"+strings.ToLower(host+"/"+org))
}

// ExternalID names an issue or pull request.
func ExternalID(owner, repo string, number int) string {
	return strings.ToLower(owner+"/"+repo) + "#" + strconv.Itoa(number)
}

func repoPrefix(owner, repo string) string { return strings.ToLower(owner + "/" + repo) }

// The cursor between batches and runs.
type cursorState struct {
	// Since is, per repository, the newest update time read, RFC 3339.
	Since map[string]string `json:"since,omitempty"`
	// Access is, per repository, the ACL token its documents last carried.
	Access map[string]string `json:"access,omitempty"`
	// LastFull is when the last run that listed every issue ended (Unix).
	LastFull int64 `json:"last_full,omitempty"`

	// The run in progress.
	Repos []runRepo `json:"repos,omitempty"`
	I     int       `json:"i,omitempty"`
	Page  int       `json:"page,omitempty"`
	Full  bool      `json:"full,omitempty"`
	// Newest is the newest update time seen in the current repository.
	Newest string `json:"newest,omitempty"`
	// Seen holds, in a full run, the issue numbers listed so far in the
	// current repository.
	Seen []int `json:"seen,omitempty"`
}

type runRepo struct {
	Name   string `json:"name"` // as GitHub spells it
	Access string `json:"access"`
}

// NextBatch implements connector.Connector.
func (c *Connector) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	var st cursorState
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			return connector.Batch{}, fmt.Errorf("github: bad cursor: %w", err)
		}
	}
	if st.Since == nil {
		st.Since = map[string]string{}
	}
	if st.Access == nil {
		st.Access = map[string]string{}
	}
	var events []connector.Event
	var err error
	if st.Repos == nil {
		events, err = c.start(ctx, &st)
	} else {
		events, err = c.page(ctx, &st)
	}
	if err != nil {
		return connector.Batch{}, err
	}
	more := st.Repos != nil
	b, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(b), More: more}, nil
}

// start begins a run: the repositories, their memberships, and removal of
// repositories that are gone.
func (c *Connector) start(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	repos, err := c.listRepos(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(repos, func(i, j int) bool {
		return strings.ToLower(repos[i].GetName()) < strings.ToLower(repos[j].GetName())
	})
	var events []connector.Event
	people := map[string]profile{}
	unmatched := map[string]bool{}
	run := make([]runRepo, 0, len(repos))
	current := map[string]bool{}
	orgDone := false
	for _, r := range repos {
		name := r.GetName()
		key := repoPrefix(c.owner, name)
		current[key] = true
		var access string
		var members []string
		switch visibility(r) {
		case "public":
			access = acl.Public
		case "internal":
			access = OrgGroup(c.host, c.owner)
			if !orgDone {
				orgDone = true
				logins, err := c.orgMembers(ctx)
				if err != nil {
					return nil, err
				}
				members = c.matchEmails(ctx, logins, people, unmatched)
				events = append(events, connector.Group{Group: access, Members: members})
			}
		default:
			access = RepoGroup(c.host, c.owner, name)
			logins, err := c.collaborators(ctx, name)
			if err != nil {
				return nil, err
			}
			members = c.matchEmails(ctx, logins, people, unmatched)
			events = append(events, connector.Group{Group: access, Members: members})
		}
		if prev, ok := st.Access[key]; ok && prev != access {
			// The visibility changed: read the repository again in full so
			// every document carries the new ACL, and empty the group the
			// repository no longer uses.
			delete(st.Since, key)
			events = append(events, clearGroup(prev)...)
		}
		st.Access[key] = access
		run = append(run, runRepo{Name: name, Access: access})
	}
	// Repositories gone or out of scope lose their documents.
	var gone []string
	for key := range st.Access {
		if !current[key] {
			gone = append(gone, key)
		}
	}
	sort.Strings(gone)
	for _, key := range gone {
		events = append(events, connector.RetainRange{From: key + "#", To: key + "$"})
		events = append(events, clearGroup(st.Access[key])...)
		delete(st.Access, key)
		delete(st.Since, key)
	}
	emails := make([]string, 0, len(people))
	for e := range people {
		emails = append(emails, e)
	}
	sort.Strings(emails)
	for _, e := range emails {
		if p := people[e]; p.name != "" {
			events = append(events, connector.Person{Email: e, Name: p.name})
		}
	}
	if len(unmatched) > 0 {
		c.log.Warn("github: some people have no email Quarry can match; they see only public documents until added to the source's emails map",
			"owner", c.owner, "people", len(unmatched))
	}
	st.Full = st.LastFull == 0 || c.now().Sub(time.Unix(st.LastFull, 0)) >= c.reconcile
	st.Repos, st.I, st.Page, st.Newest, st.Seen = run, 0, 1, "", nil
	if len(run) == 0 {
		c.finish(st)
	}
	return events, nil
}

// clearGroup empties a repository's group once nothing uses it. The
// organization's group is left alone: other repositories may use it.
func clearGroup(token string) []connector.Event {
	if strings.HasPrefix(token, acl.Group("github", "repo:")) {
		return []connector.Event{connector.Group{Group: token}}
	}
	return nil
}

func visibility(r *gh.Repository) string {
	if v := r.GetVisibility(); v != "" {
		return v
	}
	if r.GetPrivate() {
		return "private"
	}
	return "public"
}

// finish ends a run.
func (c *Connector) finish(st *cursorState) {
	if st.Full {
		st.LastFull = c.now().Unix()
	}
	st.Repos, st.I, st.Page, st.Full, st.Newest, st.Seen = nil, 0, 0, false, "", nil
}

// page reads one page of the current repository's issues.
func (c *Connector) page(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	repo := st.Repos[st.I]
	key := repoPrefix(c.owner, repo.Name)
	since := st.Since[key]
	opts := &gh.IssueListByRepoOptions{State: "all", Direction: "asc", ListOptions: gh.ListOptions{Page: st.Page, PerPage: c.perPage}}
	if st.Full {
		opts.Sort = "created"
	} else {
		opts.Sort = "updated"
		if since != "" {
			t, err := time.Parse(time.RFC3339, since)
			if err != nil {
				return nil, fmt.Errorf("github: bad cursor time %q", since)
			}
			opts.Since = t
		}
	}
	var issues []*gh.Issue
	var resp *gh.Response
	err := c.call(ctx, func() error {
		var err error
		issues, resp, err = c.api.Issues.ListByRepo(ctx, c.owner, repo.Name, opts)
		return err
	})
	if notFound(err) {
		// Deleted or made unreadable between listing and reading: the next
		// run's listing removes it.
		issues, resp = nil, &gh.Response{}
	} else if err != nil {
		return nil, fmt.Errorf("github: issues of %s: %w", key, err)
	}
	var events []connector.Event
	for _, is := range issues {
		if !c.wanted(is) {
			continue
		}
		updated := is.GetUpdatedAt().UTC().Format(time.RFC3339)
		if st.Full {
			st.Seen = append(st.Seen, is.GetNumber())
		}
		if updated > st.Newest {
			st.Newest = updated
		}
		if since != "" && updated <= since {
			continue // unchanged since the last run
		}
		doc, err := c.document(ctx, repo, is)
		if err != nil {
			return nil, err
		}
		events = append(events, connector.Upsert{Doc: doc})
	}
	if resp.NextPage != 0 {
		st.Page = resp.NextPage
		return events, nil
	}
	// The repository is done.
	if st.Full {
		keep := make([]string, len(st.Seen))
		for i, n := range st.Seen {
			keep[i] = ExternalID(c.owner, repo.Name, n)
		}
		events = append(events, connector.RetainRange{From: key + "#", To: key + "$", Keep: keep})
	}
	if st.Newest > since {
		st.Since[key] = st.Newest
	}
	st.I, st.Page, st.Newest, st.Seen = st.I+1, 1, "", nil
	if st.I >= len(st.Repos) {
		c.finish(st)
	}
	return events, nil
}

func (c *Connector) wanted(is *gh.Issue) bool {
	if is.IsPullRequest() {
		return c.prs
	}
	return c.issues
}

// document renders an issue or pull request and its comments.
func (c *Connector) document(ctx context.Context, repo runRepo, is *gh.Issue) (connector.Document, error) {
	full := c.owner + "/" + repo.Name
	var b strings.Builder
	kind := "Issue"
	if is.IsPullRequest() {
		kind = "Pull request"
	}
	state := is.GetState()
	if is.IsPullRequest() && is.GetPullRequestLinks().GetMergedAt().Time.Unix() > 0 {
		state = "merged"
	}
	fmt.Fprintf(&b, "%s #%d in %s, %s. Opened by %s on %s.", kind, is.GetNumber(), full, state,
		is.GetUser().GetLogin(), is.GetCreatedAt().UTC().Format("2006-01-02"))
	if len(is.Labels) > 0 {
		names := make([]string, 0, len(is.Labels))
		for _, l := range is.Labels {
			names = append(names, l.GetName())
		}
		fmt.Fprintf(&b, " Labels: %s.", strings.Join(names, ", "))
	}
	if len(is.Assignees) > 0 {
		names := make([]string, 0, len(is.Assignees))
		for _, a := range is.Assignees {
			names = append(names, a.GetLogin())
		}
		fmt.Fprintf(&b, " Assigned to %s.", strings.Join(names, ", "))
	}
	if body := strings.TrimSpace(is.GetBody()); body != "" {
		b.WriteString("\n\n" + body)
	}
	if c.comments && is.GetComments() > 0 {
		comments, err := c.listComments(ctx, repo.Name, is.GetNumber())
		if err != nil {
			return connector.Document{}, err
		}
		for _, cm := range comments {
			if body := strings.TrimSpace(cm.GetBody()); body != "" {
				fmt.Fprintf(&b, "\n\nComment by %s on %s:\n%s", cm.GetUser().GetLogin(), cm.GetCreatedAt().UTC().Format("2006-01-02"), body)
			}
		}
	}
	return connector.Document{
		ExternalID: ExternalID(c.owner, repo.Name, is.GetNumber()),
		Title:      is.GetTitle(),
		Text:       b.String(),
		URL:        is.GetHTMLURL(),
		Author:     is.GetUser().GetLogin(),
		UpdatedAt:  is.GetUpdatedAt().Unix(),
		ACL:        []string{repo.Access},
	}, nil
}

func (c *Connector) listComments(ctx context.Context, repo string, number int) ([]*gh.IssueComment, error) {
	var out []*gh.IssueComment
	opts := &gh.IssueListCommentsOptions{ListOptions: gh.ListOptions{PerPage: c.perPage}}
	for {
		var page []*gh.IssueComment
		var resp *gh.Response
		err := c.call(ctx, func() error {
			var err error
			page, resp, err = c.api.Issues.ListComments(ctx, c.owner, repo, number, opts)
			return err
		})
		if notFound(err) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("github: comments of %s: %w", ExternalID(c.owner, repo, number), err)
		}
		out = append(out, page...)
		if resp.NextPage == 0 || len(out) >= maxComments {
			return out, nil
		}
		opts.Page = resp.NextPage
	}
}

// Fetch implements connector.Fetcher: one issue or pull request, read live
// with its repository's current ACL.
func (c *Connector) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	full, num, ok := strings.Cut(externalID, "#")
	owner, name, ok2 := strings.Cut(full, "/")
	number, err := strconv.Atoi(num)
	if !ok || !ok2 || err != nil || !strings.EqualFold(owner, c.owner) {
		return connector.Document{}, connector.ErrGone
	}
	var r *gh.Repository
	err = c.call(ctx, func() error {
		var err error
		r, _, err = c.api.Repositories.Get(ctx, c.owner, name)
		return err
	})
	if notFound(err) {
		return connector.Document{}, connector.ErrGone
	}
	if err != nil {
		return connector.Document{}, err
	}
	if len(c.repos) > 0 && !c.repos[strings.ToLower(r.GetName())] {
		return connector.Document{}, connector.ErrGone
	}
	var is *gh.Issue
	err = c.call(ctx, func() error {
		var err error
		is, _, err = c.api.Issues.Get(ctx, c.owner, r.GetName(), number)
		return err
	})
	if notFound(err) {
		return connector.Document{}, connector.ErrGone
	}
	if err != nil {
		return connector.Document{}, err
	}
	if !c.wanted(is) {
		return connector.Document{}, connector.ErrGone
	}
	access := acl.Public
	switch visibility(r) {
	case "internal":
		access = OrgGroup(c.host, c.owner)
	case "private":
		access = RepoGroup(c.host, c.owner, r.GetName())
	}
	return c.document(ctx, runRepo{Name: r.GetName(), Access: access}, is)
}

// listRepos lists the repositories in scope.
func (c *Connector) listRepos(ctx context.Context) ([]*gh.Repository, error) {
	isOrg, err := c.isOrg(ctx)
	if err != nil {
		return nil, err
	}
	var all []*gh.Repository
	page := 1
	for page != 0 {
		var repos []*gh.Repository
		var resp *gh.Response
		err := c.call(ctx, func() error {
			var err error
			lo := gh.ListOptions{Page: page, PerPage: c.perPage}
			if isOrg {
				repos, resp, err = c.api.Repositories.ListByOrg(ctx, c.owner, &gh.RepositoryListByOrgOptions{Type: "all", ListOptions: lo})
			} else {
				// A user's private repositories are listed only to the user.
				repos, resp, err = c.api.Repositories.ListByAuthenticatedUser(ctx, &gh.RepositoryListByAuthenticatedUserOptions{Affiliation: "owner", ListOptions: lo})
			}
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("github: repositories of %s: %w", c.owner, err)
		}
		for _, r := range repos {
			if !isOrg && !strings.EqualFold(r.GetOwner().GetLogin(), c.owner) {
				continue
			}
			if len(c.repos) > 0 && !c.repos[strings.ToLower(r.GetName())] {
				continue
			}
			all = append(all, r)
		}
		page = resp.NextPage
	}
	return all, nil
}

func (c *Connector) isOrg(ctx context.Context) (bool, error) {
	c.mu.Lock()
	if c.ownerChecked {
		defer c.mu.Unlock()
		return c.ownerIsOrg, nil
	}
	c.mu.Unlock()
	var u *gh.User
	err := c.call(ctx, func() error {
		var err error
		u, _, err = c.api.Users.Get(ctx, c.owner)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("github: owner %s: %w", c.owner, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ownerIsOrg, c.ownerChecked = u.GetType() == "Organization", true
	return c.ownerIsOrg, nil
}

func (c *Connector) collaborators(ctx context.Context, repo string) ([]string, error) {
	var logins []string
	opts := &gh.ListCollaboratorsOptions{Affiliation: "all", ListOptions: gh.ListOptions{PerPage: c.perPage}}
	for {
		var users []*gh.User
		var resp *gh.Response
		err := c.call(ctx, func() error {
			var err error
			users, resp, err = c.api.Repositories.ListCollaborators(ctx, c.owner, repo, opts)
			return err
		})
		if forbidden(err) {
			// Listing collaborators needs push access. Without it nobody is
			// known to read the repository, so its documents stay hidden.
			c.log.Warn("github: the token cannot list a private repository's collaborators; its documents are visible to no one", "repo", c.owner+"/"+repo)
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("github: collaborators of %s/%s: %w", c.owner, repo, err)
		}
		for _, u := range users {
			logins = append(logins, u.GetLogin())
		}
		if resp.NextPage == 0 {
			return logins, nil
		}
		opts.Page = resp.NextPage
	}
}

func (c *Connector) orgMembers(ctx context.Context) ([]string, error) {
	var logins []string
	opts := &gh.ListMembersOptions{ListOptions: gh.ListOptions{PerPage: c.perPage}}
	for {
		var users []*gh.User
		var resp *gh.Response
		err := c.call(ctx, func() error {
			var err error
			users, resp, err = c.api.Organizations.ListMembers(ctx, c.owner, opts)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("github: members of %s: %w", c.owner, err)
		}
		for _, u := range users {
			logins = append(logins, u.GetLogin())
		}
		if resp.NextPage == 0 {
			return logins, nil
		}
		opts.Page = resp.NextPage
	}
}

// matchEmails turns logins into emails: the config's map first, then the
// public email on the person's profile. Logins with neither are counted in
// unmatched and left out.
func (c *Connector) matchEmails(ctx context.Context, logins []string, people map[string]profile, unmatched map[string]bool) []string {
	members := []string{}
	for _, login := range logins {
		p := c.profile(ctx, login)
		if p.email == "" {
			unmatched[strings.ToLower(login)] = true
			continue
		}
		members = append(members, p.email)
		if _, ok := people[p.email]; !ok || people[p.email].name == "" {
			people[p.email] = p
		}
	}
	sort.Strings(members)
	return members
}

func (c *Connector) profile(ctx context.Context, login string) profile {
	key := strings.ToLower(login)
	c.mu.Lock()
	if c.now().Sub(c.profilesAt) > profileTTL {
		c.profiles, c.profilesAt = map[string]profile{}, c.now()
	}
	p, ok := c.profiles[key]
	c.mu.Unlock()
	if ok {
		return p
	}
	var u *gh.User
	err := c.call(ctx, func() error {
		var err error
		u, _, err = c.api.Users.Get(ctx, login)
		return err
	})
	if err == nil {
		p = profile{email: acl.NormalizeEmail(u.GetEmail()), name: u.GetName()}
	} else if ctx.Err() == nil {
		c.log.Debug("github: could not read a profile", "login", login, "error", err)
	}
	if e := c.emails[key]; e != "" {
		p.email = e
	}
	if p.name == "" {
		p.name = login
	}
	if err == nil || c.emails[key] != "" {
		c.mu.Lock()
		c.profiles[key] = p
		c.mu.Unlock()
	}
	return p
}

// call runs one API request, waiting out rate limits (up to maxWait) and
// retrying server errors a few times.
func (c *Connector) call(ctx context.Context, fn func() error) error {
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}
		var wait time.Duration
		var rl *gh.RateLimitError
		var abuse *gh.AbuseRateLimitError
		var resp *gh.ErrorResponse
		switch {
		case errors.As(err, &rl):
			wait = time.Until(rl.Rate.Reset.Time) + 2*time.Second
		case errors.As(err, &abuse):
			wait = time.Minute
			if abuse.RetryAfter != nil {
				wait = *abuse.RetryAfter
			}
		case errors.As(err, &resp) && resp.Response != nil && resp.Response.StatusCode >= 500 && attempt < 4:
			wait, backoff = backoff, backoff*2
		default:
			return err
		}
		if wait > maxWait || attempt >= 6 {
			return fmt.Errorf("github: rate limited for %s; the run will be retried: %w", wait.Round(time.Second), err)
		}
		c.log.Info("github: waiting before retrying", "wait", wait.Round(time.Second), "error", err)
		if err := c.sleep(ctx, max(wait, 0)); err != nil {
			return err
		}
	}
}

func statusOf(err error) int {
	var resp *gh.ErrorResponse
	if errors.As(err, &resp) && resp.Response != nil {
		return resp.Response.StatusCode
	}
	return 0
}

func notFound(err error) bool {
	s := statusOf(err)
	return s == http.StatusNotFound || s == http.StatusGone
}

func forbidden(err error) bool { return statusOf(err) == http.StatusForbidden }
