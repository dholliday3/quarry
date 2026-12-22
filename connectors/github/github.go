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
//	 "emails": {"octocat": "octo@acme.com"}, "prune_hours": 6,
//	 "api_url": "https://github.example.com/api/v3/"}
//
// repos limits the run to those repositories (names without the owner);
// empty means every repository the token can read under owner. api_url is
// for GitHub Enterprise Server and needs custom endpoints allowed.
//
// A run starts with one batch that lists the repositories, sets the
// organization's membership and removes repositories that are gone. Then,
// per repository, one batch reads its collaborators and further batches
// read its issues a page at a time.
//
// Normal runs read what changed since the last run, in windows of update
// time rather than page numbers, so an issue updated during the run is not
// skipped, then re-read issues whose comments were edited. Every
// prune_hours (6 by default; 0 means every run; reconcile_hours is its
// older name) a run prunes: it lists every issue, reading only those
// changed, and ends each repository with RetainRange, so deleted or
// transferred issues are removed. A repository whose listing fails is left
// as it is and named in the prune's error; the next prune lists it again.
// Before removing an issue that a previous run indexed,
// it reads that issue directly, so a listing that shifted while it was
// paged cannot delete a live issue. Repositories that are gone or out of
// scope are removed on every run. A repository whose visibility changed is
// read again in full; when its audience narrowed, its documents are hidden
// until then. A repository with issues turned off has its pull requests
// read through the pull requests API.
//
// The token needs read access to the repositories' issues and pull requests
// (metadata, issues and pull requests on a fine-grained token, or repo on a
// classic one). Listing collaborators of private repositories needs push
// access; without it a private repository's documents are visible to no one,
// and the run logs a warning. A repository the token cannot list issues of
// is skipped with a warning and keeps what was indexed.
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

	"time"

	gh "github.com/google/go-github/v90/github"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/connutil"
)

// Kind is the source kind this package registers.
const Kind = "github"

// DefaultAPI is GitHub's REST API base.
const DefaultAPI = "https://api.github.com/"

// DefaultPruneHours is how often a source prunes when neither it nor the
// server says (connectors.github.prune_hours).
const DefaultPruneHours = 6

// Config is a github source's config.
type Config struct {
	Token           string            `json:"token"`
	Owner           string            `json:"owner"`
	Repos           []string          `json:"repos"`
	IncludeIssues   *bool             `json:"include_issues"`
	IncludePRs      *bool             `json:"include_prs"`
	IncludeComments *bool             `json:"include_comments"`
	Emails          map[string]string `json:"emails"`
	PruneHours      *int              `json:"prune_hours"`
	// ReconcileHours is prune_hours's older name; prune_hours wins.
	ReconcileHours *int   `json:"reconcile_hours"`
	APIURL         string `json:"api_url"`
}

// Connector reads one owner's repositories.
type Connector struct {
	owner                 string
	repos                 map[string]bool // lowercased names; empty means all
	issues, prs, comments bool
	emails                map[string]string
	// prune is how often a run lists every issue to remove deleted ones.
	prune   time.Duration
	host    string
	api     *gh.Client
	log     *slog.Logger
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
	perPage int
	// Profile lookups this run, and logins left for the next run.
	lookups, deferred        int
	ownerIsOrg, ownerChecked bool
}

const (
	defaultPerPage = 100
	// maxComments caps the comments read per issue; the newest are kept.
	maxComments = 500
	// profileTTL is how long a looked-up email is trusted; profileKeep how
	// long an unused one is kept.
	profileTTL  = 24 * time.Hour
	profileKeep = 30 * 24 * time.Hour
	// maxLookups caps profile lookups per run, so a large organization's
	// first runs spread them out rather than spend the rate limit at once.
	maxLookups = 1000
	// maxVerify caps the issues a reconciling run reads one by one before
	// removing them; the rest are kept until the next reconciling run.
	maxVerify = 100
)

// New is the github Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := env.DecodeConfig(config, &cfg); err != nil {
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
		emails: map[string]string{}, log: env.Log, now: time.Now, sleep: connutil.Sleep, perPage: defaultPerPage}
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
	if len(cfg.Repos) > 0 && len(c.repos) == 0 {
		// An empty list means every repository; a list of blanks is a mistake.
		return nil, errors.New("github source config: repos has no names")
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
	var err error
	if c.prune, err = env.PruneEvery(Kind, cfg.PruneHours, cfg.ReconcileHours, DefaultPruneHours); err != nil {
		return nil, fmt.Errorf("github source config: %w", err)
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	base := cfg.APIURL
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	base, err = env.Endpoint(base, DefaultAPI)
	if err != nil {
		return nil, fmt.Errorf("github source config: %w", err)
	}
	var hc http.Client
	if env.HTTP != nil {
		hc = *env.HTTP
	} else {
		hc.Timeout = 60 * time.Second
	}
	// GitHub answers a moved repository or a transferred issue with a
	// redirect. Following it would read another repository under this one's
	// name and ACL, so a redirect counts as gone.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	opts := []gh.ClientOptionsFunc{gh.WithHTTPClient(&hc), gh.WithAuthToken(cfg.Token)}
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
	// Since is, per repository, the update time from which the next run
	// reads, RFC 3339.
	Since map[string]string `json:"since,omitempty"`
	// Access is, per repository, the ACL token its documents last carried.
	Access map[string]string `json:"access,omitempty"`
	// Known is, per repository, the issue numbers that may be indexed: what
	// the last reconciling run listed, and what was read since.
	Known map[string]numSet `json:"known,omitempty"`
	// Prune is when the last prune ran and what it could not list.
	Prune connector.PruneState `json:"prune"`
	// LastFull is Prune.Last as cursors before prune_hours kept it; it is
	// read once and moved there.
	LastFull int64 `json:"last_full,omitempty"`
	// PruneFailed names the repositories this prune could not list.
	PruneFailed []string `json:"prune_failed,omitempty"`
	// People caches looked-up profiles by lowercased login.
	People map[string]person `json:"people,omitempty"`

	// The run in progress.
	Started int64     `json:"started,omitempty"`
	Repos   []runRepo `json:"repos,omitempty"`
	I       int       `json:"i,omitempty"`
	// Step is where the current repository is: "" for its members, "list"
	// for its issues, "comments" for issues with edited comments.
	Step string `json:"step,omitempty"`
	Page int    `json:"page,omitempty"`
	// After is GitHub's cursor for Page, when its listing gives one: past
	// some thousands of issues a page number alone is refused.
	After string `json:"after,omitempty"`
	// Window is the lower bound of update time being read, RFC 3339.
	Window string `json:"window,omitempty"`
	Full   bool   `json:"full,omitempty"`
	// Newest is the newest update time listed in the current repository.
	Newest string `json:"newest,omitempty"`
	// From is GitHub's time when the current repository's listing began.
	From string `json:"from,omitempty"`
	// In a reconciling run, the current repository's issue numbers listed
	// (Listed) and among them those indexed (Seen).
	Listed numSet `json:"listed,omitempty"`
	Seen   numSet `json:"seen,omitempty"`
}

type runRepo struct {
	Name   string `json:"name"` // as GitHub spells it
	Access string `json:"access"`
	// Collab: the ACL is the repository's own group, read from its
	// collaborators. NoIssues: issues are turned off, so pull requests are
	// read through the pull requests API.
	Collab   bool `json:"collab,omitempty"`
	NoIssues bool `json:"no_issues,omitempty"`
}

type person struct {
	Email string `json:"e,omitempty"`
	Name  string `json:"n,omitempty"`
	At    int64  `json:"t"`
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
	if st.Known == nil {
		st.Known = map[string]numSet{}
	}
	if st.People == nil {
		st.People = map[string]person{}
	}
	if st.Repos != nil && st.Started != 0 && c.now().Sub(time.Unix(st.Started, 0)) > connutil.MaxRunAge {
		c.log.Warn("github: a run went on too long; starting again so memberships are current", "owner", c.owner)
		st.Repos = nil
	}
	var events []connector.Event
	var err error
	if st.Repos == nil {
		events, err = c.start(ctx, &st)
	} else {
		events, err = c.step(ctx, &st)
	}
	if err != nil {
		return connector.Batch{}, err
	}
	more := st.Repos != nil
	if !more && c.deferred > 0 {
		c.log.Warn("github: some profiles were not looked up this run to spare the rate limit; those people get access on a later run",
			"owner", c.owner, "people", c.deferred)
	}
	b, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(b), More: more}, nil
}

// start begins a run: the repositories, the organization's members, and
// removal of repositories that are gone.
func (c *Connector) start(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	c.lookups, c.deferred = 0, 0
	repos, err := c.listRepos(ctx)
	if err != nil {
		return nil, err
	}
	if len(repos) == 0 && len(st.Access) > 0 {
		// More likely a token that lost its access than an owner with no
		// repositories left; removing everything on that word is too much.
		return nil, fmt.Errorf("github: no repositories of %s are readable any more; check the token's access (remove the source to delete its documents)", c.owner)
	}
	for login, p := range st.People {
		if c.now().Sub(time.Unix(p.At, 0)) > profileKeep {
			delete(st.People, login)
		}
	}
	sort.Slice(repos, func(i, j int) bool {
		return strings.ToLower(repos[i].GetName()) < strings.ToLower(repos[j].GetName())
	})
	var events []connector.Event
	people := map[string]string{}
	unmatched := map[string]bool{}
	run := make([]runRepo, 0, len(repos))
	current := map[string]bool{}
	orgDone := false
	for _, r := range repos {
		name := r.GetName()
		key := repoPrefix(c.owner, name)
		current[key] = true
		rr := runRepo{Name: name, NoIssues: r.HasIssues != nil && !*r.HasIssues}
		switch visibility(r) {
		case "public":
			rr.Access = acl.Public
		case "internal":
			rr.Access = OrgGroup(c.host, c.owner)
			if !orgDone {
				orgDone = true
				logins, err := c.orgMembers(ctx)
				if err != nil {
					return nil, err
				}
				members := c.matchEmails(ctx, st, logins, people, unmatched)
				events = append(events, connector.Group{Group: rr.Access, Members: members})
			}
		default:
			rr.Access = RepoGroup(c.host, c.owner, name)
			rr.Collab = true
		}
		if prev, ok := st.Access[key]; ok && prev != rr.Access {
			// The visibility changed: read the repository again in full so
			// every document carries the new ACL, and empty the group the
			// repository no longer uses. Unless it became public, its old
			// audience may be wider than the new one, so its documents are
			// removed now and come back as they are read.
			delete(st.Since, key)
			events = append(events, clearGroup(prev)...)
			if rr.Access != acl.Public {
				events = append(events, connector.RetainRange{From: key + "#", To: key + "$"})
			}
		}
		st.Access[key] = rr.Access
		run = append(run, rr)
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
		delete(st.Known, key)
	}
	events = append(events, personEvents(people)...)
	c.warnUnmatched(unmatched)
	if st.LastFull != 0 && st.Prune.Last == 0 && st.Prune.Tried == 0 {
		st.Prune.Last, st.Prune.Tried = st.LastFull, st.LastFull
	}
	st.LastFull = 0
	st.Full = st.Prune.Due(c.now(), c.prune)
	st.PruneFailed = nil
	st.Started = c.now().Unix()
	st.Repos, st.I = run, 0
	c.resetRepo(st)
	if len(run) == 0 {
		c.finish(st)
	}
	return events, nil
}

func personEvents(people map[string]string) []connector.Event {
	emails := make([]string, 0, len(people))
	for e := range people {
		emails = append(emails, e)
	}
	sort.Strings(emails)
	var events []connector.Event
	for _, e := range emails {
		events = append(events, connector.Person{Email: e, Name: people[e]})
	}
	return events
}

func (c *Connector) warnUnmatched(unmatched map[string]bool) {
	if len(unmatched) > 0 {
		c.log.Warn("github: some people have no email Quarry can match; they see only public documents until added to the source's emails map",
			"owner", c.owner, "people", len(unmatched))
	}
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

func (c *Connector) resetRepo(st *cursorState) {
	st.Step, st.Page, st.After, st.Window, st.Newest, st.From, st.Listed, st.Seen = "", 1, "", "", "", "", nil, nil
}

// next moves to the next repository, or ends the run.
func (c *Connector) next(st *cursorState) {
	st.I++
	c.resetRepo(st)
	if st.I >= len(st.Repos) {
		c.finish(st)
	}
}

// finish ends a run.
func (c *Connector) finish(st *cursorState) {
	if st.Full {
		st.Prune.Finish(c.now(), st.PruneFailed)
		if len(st.PruneFailed) > 0 {
			c.log.Warn("github: the prune left some repositories as they were; the next prune lists them again",
				"owner", c.owner, "error", st.Prune.Error)
		}
		st.PruneFailed = nil
	}
	st.Repos, st.I, st.Full, st.Started = nil, 0, false, 0
	c.resetRepo(st)
	st.Page = 0
}

func (st *cursorState) known(key string, n int) {
	s := st.Known[key]
	s.add(n)
	st.Known[key] = s
}

func parseTime(s string) time.Time {
	t, _ := time.Parse(time.RFC3339, s)
	return t
}

func formatTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// step does the next piece of the current repository.
func (c *Connector) step(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	repo := st.Repos[st.I]
	key := repoPrefix(c.owner, repo.Name)
	if len(c.repos) > 0 && !c.repos[strings.ToLower(repo.Name)] {
		// Taken out of scope during the run: the next run removes it.
		c.next(st)
		return nil, nil
	}
	switch st.Step {
	case "list":
		if repo.NoIssues {
			return c.listPulls(ctx, st, repo, key)
		}
		return c.listIssues(ctx, st, repo, key)
	case "comments":
		return c.editedComments(ctx, st, repo, key)
	}
	// The repository's members, then its issues from where the last run
	// ended (less the overlap).
	st.Step = "list"
	if since := st.Since[key]; since != "" && !st.Full {
		st.Window = formatTime(parseTime(since).Add(-connutil.Overlap))
	}
	if !repo.Collab {
		return nil, nil
	}
	logins, err := c.collaborators(ctx, repo.Name)
	if err != nil {
		return nil, err
	}
	people := map[string]string{}
	unmatched := map[string]bool{}
	members := c.matchEmails(ctx, st, logins, people, unmatched)
	c.warnUnmatched(unmatched)
	return append([]connector.Event{connector.Group{Group: repo.Access, Members: members}}, personEvents(people)...), nil
}

// skip leaves a repository the token cannot read as it is indexed. In a
// prune, nothing of it is removed, and the prune's error names it.
func (c *Connector) skip(st *cursorState, key string, err error) {
	c.log.Warn("github: cannot read this repository's issues; it keeps what was indexed", "repo", key, "error", err)
	if st.Full {
		st.PruneFailed = append(st.PruneFailed, fmt.Sprintf("%s: %v", key, err))
	}
	c.next(st)
}

// listIssues reads one page of the current repository's issues and pull
// requests through the issues API.
func (c *Connector) listIssues(ctx context.Context, st *cursorState, repo runRepo, key string) ([]connector.Event, error) {
	since := st.Since[key]
	opts := &gh.IssueListByRepoOptions{State: "all", Direction: "asc", ListCursorOptions: gh.ListCursorOptions{After: st.After},
		ListOptions: gh.ListOptions{Page: st.Page, PerPage: c.perPage}}
	if st.Full {
		opts.Sort = "created"
	} else {
		opts.Sort = "updated"
		if st.Window != "" {
			opts.Since = parseTime(st.Window)
		}
	}
	var issues []*gh.Issue
	var resp *gh.Response
	err := c.call(ctx, func() error {
		var err error
		issues, resp, err = c.api.Issues.ListByRepo(ctx, c.owner, repo.Name, opts)
		return err
	})
	if refused(err) {
		c.skip(st, key, err)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("github: issues of %s: %w", key, err)
	}
	c.began(st, resp)
	var events []connector.Event
	for _, is := range issues {
		updated := formatTime(is.GetUpdatedAt().Time)
		if updated > st.Newest {
			st.Newest = updated
		}
		if st.Full {
			st.Listed.add(is.GetNumber())
		}
		if !c.wanted(is) {
			continue
		}
		if st.Full {
			st.Seen.add(is.GetNumber())
			if since != "" && updated < since {
				continue // unchanged since the last run
			}
		}
		doc, err := c.document(ctx, repo, is)
		if err != nil {
			return nil, err
		}
		st.known(key, is.GetNumber())
		events = append(events, connector.Upsert{Doc: doc})
	}
	if resp.NextPage != 0 || resp.After != "" {
		if st.Full {
			st.Page, st.After = resp.NextPage, resp.After
			return events, nil
		}
		// Read on from the last update time rather than by page number:
		// an issue updated meanwhile moves to the end of the listing
		// instead of pushing an unread one back onto a page already read.
		last := formatTime(issues[len(issues)-1].GetUpdatedAt().Time)
		if last > st.Window {
			st.Window, st.Page, st.After = last, 1, ""
		} else {
			st.Page, st.After = resp.NextPage, resp.After // a page of one second; page on
		}
		return events, nil
	}
	more, err := c.listed(ctx, st, repo, key)
	return append(events, more...), err
}

// began notes GitHub's time when a repository's listing began.
func (c *Connector) began(st *cursorState, resp *gh.Response) {
	if st.From != "" {
		return
	}
	t := c.now()
	if resp != nil && resp.Response != nil {
		if d, err := http.ParseTime(resp.Header.Get("Date")); err == nil {
			t = d
		}
	}
	st.From = formatTime(t)
}

// listed ends a repository's listing: a reconciling run removes what is
// gone; a normal run then re-reads issues with edited comments.
func (c *Connector) listed(ctx context.Context, st *cursorState, repo runRepo, key string) ([]connector.Event, error) {
	since := st.Since[key]
	var events []connector.Event
	if st.Full {
		more, complete, err := c.verify(ctx, st, repo, key)
		if err != nil {
			return nil, err
		}
		events = append(events, more...)
		keep := make([]string, 0, st.Seen.len())
		st.Seen.each(func(n int) { keep = append(keep, ExternalID(c.owner, repo.Name, n)) })
		events = append(events, connector.RetainRange{From: key + "#", To: key + "$", Keep: keep})
		st.Known[key] = st.Listed
		if complete && st.From > since {
			// Everything updated before this listing began was read, so
			// the next run starts from then. Not from Newest: an issue
			// updated meanwhile on a page already read is not in it. When
			// some unlisted issues were left unread, Since stays: the next
			// normal run then still reads their updates.
			st.Since[key] = st.From
		}
	} else if st.Newest > since {
		st.Since[key] = st.Newest
	}
	if c.comments && since != "" && !repo.NoIssues {
		st.Step, st.Page, st.Window = "comments", 1, formatTime(parseTime(since).Add(-connutil.Overlap))
		return events, nil
	}
	c.next(st)
	return events, nil
}

// verify reads, one by one, issues that may be indexed but were not listed:
// a listing paged while issues were deleted can skip a live one, and only a
// direct read tells them apart. Live ones are kept and re-read. complete is
// false when more than maxVerify were missing, so some were kept unread.
func (c *Connector) verify(ctx context.Context, st *cursorState, repo runRepo, key string) (events []connector.Event, complete bool, err error) {
	var missing []int
	st.Known[key].each(func(n int) {
		if !st.Listed.has(n) {
			missing = append(missing, n)
		}
	})
	for i, n := range missing {
		if i >= maxVerify {
			// Kept until a later reconciling run reads them.
			st.Listed.add(n)
			st.Seen.add(n)
			continue
		}
		is, err := c.issue(ctx, repo, n)
		if err != nil {
			return nil, false, err
		}
		if is == nil {
			continue // deleted or transferred
		}
		st.Listed.add(n)
		if !c.wanted(is) {
			continue
		}
		st.Seen.add(n)
		doc, err := c.document(ctx, repo, is)
		if err != nil {
			return nil, false, err
		}
		events = append(events, connector.Upsert{Doc: doc})
	}
	if len(missing) > maxVerify {
		c.log.Info("github: some unlisted issues are left for the next reconciling run", "repo", key, "issues", len(missing)-maxVerify)
		return events, false, nil
	}
	return events, true, nil
}

// issue reads one issue or pull request of a repository; nil when it is
// gone, moved or transferred.
func (c *Connector) issue(ctx context.Context, repo runRepo, number int) (*gh.Issue, error) {
	var is *gh.Issue
	var err error
	if repo.NoIssues {
		var pr *gh.PullRequest
		err = c.call(ctx, func() error {
			var err error
			pr, _, err = c.api.PullRequests.Get(ctx, c.owner, repo.Name, number)
			return err
		})
		if err == nil {
			is = prIssue(pr)
		}
	} else {
		err = c.call(ctx, func() error {
			var err error
			is, _, err = c.api.Issues.Get(ctx, c.owner, repo.Name, number)
			return err
		})
	}
	if gone(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("github: %s: %w", ExternalID(c.owner, repo.Name, number), err)
	}
	if u := is.GetRepositoryURL(); u != "" && !strings.HasSuffix(strings.ToLower(u), "/repos/"+repoPrefix(c.owner, repo.Name)) {
		return nil, nil
	}
	if is.GetNumber() != number {
		return nil, nil
	}
	return is, nil
}

// listPulls reads one page of a repository's pull requests when its issues
// are turned off, newest update first, down to where the last run ended.
func (c *Connector) listPulls(ctx context.Context, st *cursorState, repo runRepo, key string) ([]connector.Event, error) {
	since := st.Since[key]
	if !c.prs {
		if st.Full {
			st.Known[key] = nil
			c.next(st)
			return []connector.Event{connector.RetainRange{From: key + "#", To: key + "$"}}, nil
		}
		c.next(st)
		return nil, nil
	}
	opts := &gh.PullRequestListOptions{State: "all", Sort: "updated", Direction: "desc", ListOptions: gh.ListOptions{Page: st.Page, PerPage: c.perPage}}
	var pulls []*gh.PullRequest
	var resp *gh.Response
	err := c.call(ctx, func() error {
		var err error
		pulls, resp, err = c.api.PullRequests.List(ctx, c.owner, repo.Name, opts)
		return err
	})
	if refused(err) {
		c.skip(st, key, err)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("github: pull requests of %s: %w", key, err)
	}
	c.began(st, resp)
	floor := ""
	if since != "" {
		floor = formatTime(parseTime(since).Add(-connutil.Overlap))
	}
	done := resp.NextPage == 0
	var events []connector.Event
	for _, pr := range pulls {
		is := prIssue(pr)
		updated := formatTime(is.GetUpdatedAt().Time)
		if updated > st.Newest {
			st.Newest = updated
		}
		if st.Full {
			st.Listed.add(is.GetNumber())
			st.Seen.add(is.GetNumber())
		} else if floor != "" && updated < floor {
			done = true // the rest are older
			break
		}
		if since != "" && updated < floor {
			continue
		}
		doc, err := c.document(ctx, repo, is)
		if err != nil {
			return nil, err
		}
		st.known(key, is.GetNumber())
		events = append(events, connector.Upsert{Doc: doc})
	}
	if !done {
		// Newest first: an update meanwhile moves a pull request onto a page
		// already read, which can only make one be read twice.
		st.Page = resp.NextPage
		return events, nil
	}
	more, err := c.listed(ctx, st, repo, key)
	return append(events, more...), err
}

// prIssue shapes a pull request like the issue the issues API would return.
func prIssue(pr *gh.PullRequest) *gh.Issue {
	return &gh.Issue{Number: pr.Number, Title: pr.Title, Body: pr.Body, User: pr.User, Labels: pr.Labels,
		Assignees: pr.Assignees, State: pr.State, CreatedAt: pr.CreatedAt, UpdatedAt: pr.UpdatedAt,
		HTMLURL: pr.HTMLURL, Comments: pr.Comments,
		PullRequestLinks: &gh.PullRequestLinks{URL: pr.URL, HTMLURL: pr.HTMLURL, MergedAt: pr.MergedAt}}
}

// editedComments reads one page of the repository's comments updated since
// the last run and re-reads the issues whose comments were edited. A new
// comment changes its issue's update time, so it was read already.
func (c *Connector) editedComments(ctx context.Context, st *cursorState, repo runRepo, key string) ([]connector.Event, error) {
	sortBy, dir := "updated", "asc"
	window := parseTime(st.Window)
	opts := &gh.IssueListCommentsOptions{Sort: &sortBy, Direction: &dir, Since: &window, ListOptions: gh.ListOptions{Page: st.Page, PerPage: c.perPage}}
	var comments []*gh.IssueComment
	var resp *gh.Response
	err := c.call(ctx, func() error {
		var err error
		comments, resp, err = c.api.Issues.ListComments(ctx, c.owner, repo.Name, 0, opts)
		return err
	})
	if refused(err) {
		c.next(st)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("github: comments of %s: %w", key, err)
	}
	edited := map[int]bool{}
	for _, cm := range comments {
		if cm.GetUpdatedAt().Time.Sub(cm.GetCreatedAt().Time) < time.Second {
			continue
		}
		u := cm.GetIssueURL()
		if n, err := strconv.Atoi(u[strings.LastIndex(u, "/")+1:]); err == nil {
			edited[n] = true
		}
	}
	numbers := make([]int, 0, len(edited))
	for n := range edited {
		numbers = append(numbers, n)
	}
	sort.Ints(numbers)
	var events []connector.Event
	for _, n := range numbers {
		is, err := c.issue(ctx, repo, n)
		if err != nil {
			return nil, err
		}
		if is == nil || !c.wanted(is) {
			continue
		}
		doc, err := c.document(ctx, repo, is)
		if err != nil {
			return nil, err
		}
		st.known(key, n)
		events = append(events, connector.Upsert{Doc: doc})
	}
	if resp.NextPage == 0 {
		c.next(st)
		return events, nil
	}
	last := formatTime(comments[len(comments)-1].GetUpdatedAt().Time)
	if last > st.Window {
		st.Window, st.Page = last, 1
	} else {
		st.Page = resp.NextPage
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
	// A pull request listed without its comment count may still have some.
	if c.comments && (is.GetComments() > 0 || is.Comments == nil) {
		comments, err := c.listComments(ctx, repo.Name, is.GetNumber(), is.GetComments())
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

// listComments reads an issue's comments, oldest first, keeping the newest
// maxComments. count, when known, lets it start near the end.
func (c *Connector) listComments(ctx context.Context, repo string, number, count int) ([]*gh.IssueComment, error) {
	var out []*gh.IssueComment
	opts := &gh.IssueListCommentsOptions{ListOptions: gh.ListOptions{PerPage: c.perPage}}
	if count > maxComments {
		opts.Page = (count-maxComments)/c.perPage + 1
	}
	for {
		var page []*gh.IssueComment
		var resp *gh.Response
		err := c.call(ctx, func() error {
			var err error
			page, resp, err = c.api.Issues.ListComments(ctx, c.owner, repo, number, opts)
			return err
		})
		if gone(err) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("github: comments of %s: %w", ExternalID(c.owner, repo, number), err)
		}
		out = append(out, page...)
		if len(out) > maxComments {
			out = out[len(out)-maxComments:]
		}
		if resp.NextPage == 0 {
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
	if gone(err) {
		return connector.Document{}, connector.ErrGone
	}
	if err != nil {
		return connector.Document{}, err
	}
	if !strings.EqualFold(r.GetName(), name) || !strings.EqualFold(r.GetOwner().GetLogin(), c.owner) ||
		(len(c.repos) > 0 && !c.repos[strings.ToLower(r.GetName())]) {
		return connector.Document{}, connector.ErrGone
	}
	repo := runRepo{Name: r.GetName(), NoIssues: r.HasIssues != nil && !*r.HasIssues}
	switch visibility(r) {
	case "public":
		repo.Access = acl.Public
	case "internal":
		repo.Access = OrgGroup(c.host, c.owner)
	default:
		repo.Access = RepoGroup(c.host, c.owner, r.GetName())
	}
	is, err := c.issue(ctx, repo, number)
	if err != nil {
		return connector.Document{}, err
	}
	if is == nil || !c.wanted(is) {
		return connector.Document{}, connector.ErrGone
	}
	return c.document(ctx, repo, is)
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
			if !strings.EqualFold(r.GetOwner().GetLogin(), c.owner) {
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

// isOrg tells an organization from a user. A user's repositories can be
// listed only with that user's own token, so another account's token is
// refused rather than taken to mean the user has no repositories.
func (c *Connector) isOrg(ctx context.Context) (bool, error) {
	if c.ownerChecked {
		return c.ownerIsOrg, nil
	}
	var u *gh.User
	err := c.call(ctx, func() error {
		var err error
		u, _, err = c.api.Users.Get(ctx, c.owner)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("github: owner %s: %w", c.owner, err)
	}
	if u.GetType() != "Organization" {
		var me *gh.User
		err := c.call(ctx, func() error {
			var err error
			me, _, err = c.api.Users.Get(ctx, "")
			return err
		})
		if err != nil {
			return false, fmt.Errorf("github: the token's account: %w", err)
		}
		if !strings.EqualFold(me.GetLogin(), c.owner) {
			return false, fmt.Errorf("github: %s is a user, and a user's repositories can be read only with their own token, not %s's", c.owner, me.GetLogin())
		}
	}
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
		if forbidden(err) || gone(err) {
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
// unmatched and left out; people collects email -> name.
func (c *Connector) matchEmails(ctx context.Context, st *cursorState, logins []string, people map[string]string, unmatched map[string]bool) []string {
	members := []string{}
	for _, login := range logins {
		p := c.profile(ctx, st, login)
		if p.Email == "" {
			unmatched[strings.ToLower(login)] = true
			continue
		}
		members = append(members, p.Email)
		name := p.Name
		if name == "" {
			name = login
		}
		if people[p.Email] == "" || p.Name != "" {
			people[p.Email] = name
		}
	}
	sort.Strings(members)
	return members
}

// profile is a login's email and name. Lookups are cached in the cursor for
// a day, and capped per run: past the cap a stale entry is used, and a
// login never looked up waits for the next run.
func (c *Connector) profile(ctx context.Context, st *cursorState, login string) person {
	key := strings.ToLower(login)
	p, cached := st.People[key]
	if e := c.emails[key]; e != "" {
		return person{Email: e, Name: p.Name}
	}
	if cached && c.now().Sub(time.Unix(p.At, 0)) < profileTTL {
		return p
	}
	if c.lookups >= maxLookups {
		if !cached {
			c.deferred++
		}
		return p
	}
	c.lookups++
	var u *gh.User
	err := c.call(ctx, func() error {
		var err error
		u, _, err = c.api.Users.Get(ctx, login)
		return err
	})
	if err != nil {
		if ctx.Err() == nil {
			c.log.Debug("github: could not read a profile", "login", login, "error", err)
		}
		return p
	}
	p = person{Email: acl.NormalizeEmail(u.GetEmail()), Name: u.GetName(), At: c.now().Unix()}
	st.People[key] = p
	return p
}

// call runs one API request, waiting out rate limits (up to connutil.MaxWait) and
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
		r := connutil.Retry{Name: "github", Log: c.log, Sleep: c.sleep}
		if err := r.Wait(ctx, attempt, wait, err, "error", err); err != nil {
			return err
		}
	}
}

func statusOf(err error) int {
	var resp *gh.ErrorResponse
	if errors.As(err, &resp) && resp.Response != nil {
		return resp.Response.StatusCode
	}
	var redirect *gh.RedirectionError
	if errors.As(err, &redirect) {
		return redirect.StatusCode
	}
	return 0
}

// gone: deleted, made unreadable, moved or transferred.
func gone(err error) bool {
	s := statusOf(err)
	return s == http.StatusNotFound || s == http.StatusGone || (s >= 300 && s < 400)
}

// refused: GitHub will not answer this request, now or tried again, though the
// token itself is good. One repository's refusal is no reason to stop the run.
func refused(err error) bool {
	s := statusOf(err)
	return s >= 300 && s < 500 && s != http.StatusUnauthorized && s != http.StatusTooManyRequests
}

func forbidden(err error) bool {
	var rl *gh.RateLimitError
	var abuse *gh.AbuseRateLimitError
	if errors.As(err, &rl) || errors.As(err, &abuse) {
		return false
	}
	return statusOf(err) == http.StatusForbidden
}
