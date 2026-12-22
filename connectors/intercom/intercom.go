// Package intercom indexes Intercom conversations and Help Center articles
// through Intercom's REST API. Intercom has no Go SDK, and Onyx has no
// Intercom connector to port, so this one is written from Intercom's API
// reference.
//
// Each conversation is one document: how it started, then its parts
// (replies and internal notes), newest 500 parts. Its external id is
// "conversation:<created_at>:<id>", the creation time zero-padded so ids
// sort by creation; this lets a reconciling run remove deleted
// conversations one page at a time. Each article is "article:<id>".
//
// Permissions: conversations are for the workspace's teammates, never its
// customers. With conversation_access "assigned" (the default), a
// conversation assigned to a team or a teammate is for that team
// (group:intercom:team:<app>/<team>) and that teammate only; an unassigned
// one stays with every teammate (group:intercom:workspace:<app>). With
// "workspace", every teammate reads every conversation; that is a
// security opt-in, logged each time such a source is built. Intercom's
// API does not say which teammates may see every conversation regardless,
// so "assigned" can hide conversations from people who could open them in
// Intercom; it never shows one to someone who couldn't. Published articles
// are open to the workspace (public); drafts are for teammates.
//
// Config:
//
//	{"token": "secret:intercom_token", "region": "us",
//	 "conversations": true, "articles": true,
//	 "conversation_access": "assigned", "prune_hours": 24,
//	 "api_url": "https://intercom.example.com/"}
//
// region is us (default), eu or au. api_url is for tests and proxies and
// needs custom endpoints allowed.
//
// A run starts with one batch for the teammates and teams. Then it reads
// conversations updated since the last run, in windows of update time, one
// page per batch, fetching each changed conversation in full. Every
// prune_hours (24 by default; 0 means every run; reconcile_hours is its
// older name) it prunes: it lists every conversation by creation time and
// removes those Intercom no longer has, one page's range at a time, so a
// listing that fails part way has removed only from ranges it read in full;
// the run fails and the next run goes on from the page that failed.
// Last, it lists the articles (all of them, every run; they are few), reads
// those that changed and removes those that are gone.
package intercom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/connutil"
	"github.com/dholliday3/quarry/parse"
)

// Kind is the source kind this package registers.
const Kind = "intercom"

// DefaultPruneHours is how often a source prunes its conversations when
// neither it nor the server says (connectors.intercom.prune_hours).
const DefaultPruneHours = 24

// APIVersion is the Intercom-Version header sent with every request.
const APIVersion = "2.11"

var regions = map[string]struct{ api, app string }{
	"us": {"https://api.intercom.io/", "https://app.intercom.com/"},
	"eu": {"https://api.eu.intercom.io/", "https://app.eu.intercom.com/"},
	"au": {"https://api.au.intercom.io/", "https://app.au.intercom.com/"},
}

// Config is an intercom source's config.
type Config struct {
	Token              string `json:"token"`
	Region             string `json:"region"`
	Conversations      *bool  `json:"conversations"`
	Articles           *bool  `json:"articles"`
	ConversationAccess string `json:"conversation_access"`
	PruneHours         *int   `json:"prune_hours"`
	// ReconcileHours is prune_hours's older name; prune_hours wins.
	ReconcileHours *int   `json:"reconcile_hours"`
	APIURL         string `json:"api_url"`
}

// Connector reads one Intercom workspace.
type Connector struct {
	token                   string
	api, app                string // base URLs, ending in /
	conversations, articles bool
	assigned                bool
	// prune is how often a run lists every conversation to remove deleted
	// ones.
	prune   time.Duration
	http    *http.Client
	log     *slog.Logger
	now     func() time.Time
	sleep   func(context.Context, time.Duration) error
	perPage int
	// The workspace's teammates and teams, read once per run and kept for
	// Fetch. The server may share one connector between concurrent Fetches.
	teamMu sync.Mutex
	team   *roster
}

type roster struct {
	app        string
	admins     map[string]admin // by id
	teams      map[string]string
	teamAdmins map[string][]string // team id -> admin ids
}

type admin struct{ name, email string }

const (
	defaultPerPage = 150
)

// maxCarry caps the ids kept from one creation second across pages of a
// reconciling run; past it, that second is not reconciled this run. A
// variable for tests.
var maxCarry = 5000

// New is the intercom Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := env.DecodeConfig(config, &cfg); err != nil {
		return nil, fmt.Errorf("intercom source config: %w", err)
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("intercom source config: token is required")
	}
	region := strings.ToLower(strings.TrimSpace(cfg.Region))
	if region == "" {
		region = "us"
	}
	r, ok := regions[region]
	if !ok {
		return nil, fmt.Errorf("intercom source config: region is us, eu or au, not %q", cfg.Region)
	}
	c := &Connector{token: strings.TrimSpace(cfg.Token), app: r.app, conversations: true, articles: true,
		log: env.Log, now: time.Now, sleep: connutil.Sleep, perPage: defaultPerPage}
	if cfg.Conversations != nil {
		c.conversations = *cfg.Conversations
	}
	if cfg.Articles != nil {
		c.articles = *cfg.Articles
	}
	if !c.conversations && !c.articles {
		return nil, errors.New("intercom source config: conversations and articles are both off")
	}
	access := cfg.ConversationAccess
	if access == "" {
		access = env.IntercomConversationAccess
	}
	switch access {
	case "", "assigned":
		c.assigned = true
	case "workspace":
		if cfg.ConversationAccess == "workspace" && env.Log != nil {
			// The server warns once at start for its own setting; a
			// source's own choice is warned about whenever it is built
			// (made, changed, synced).
			env.Log.Warn("security opt-in: this intercom source sets conversation_access to workspace: every teammate may read every conversation, not just those assigned to them or their teams")
		}
	default:
		return nil, fmt.Errorf("intercom source config: conversation_access is assigned or workspace, not %q", cfg.ConversationAccess)
	}
	var err error
	if c.prune, err = env.PruneEvery(Kind, cfg.PruneHours, cfg.ReconcileHours, DefaultPruneHours); err != nil {
		return nil, fmt.Errorf("intercom source config: %w", err)
	}
	base := cfg.APIURL
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	if c.api, err = env.Endpoint(base, r.api); err != nil {
		return nil, fmt.Errorf("intercom source config: %w", err)
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	var hc http.Client
	if env.HTTP != nil {
		hc = *env.HTTP
	} else {
		hc.Timeout = 60 * time.Second
	}
	// The token goes only to the API's own host.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.http = &hc
	return c, nil
}

// WorkspaceGroup is the token of a workspace's teammates.
func WorkspaceGroup(app string) string {
	return acl.Group("intercom", "workspace:"+strings.ToLower(app))
}

// TeamGroup is the token of a team's teammates.
func TeamGroup(app, team string) string {
	return acl.Group("intercom", "team:"+strings.ToLower(app)+"/"+team)
}

// AdminGroup is the token of one teammate, so a teammate who leaves loses
// the conversations assigned to them at the next run.
func AdminGroup(app, admin string) string {
	return acl.Group("intercom", "admin:"+strings.ToLower(app)+"/"+admin)
}

const convPrefix, convEnd = "conversation:", "conversation;"
const articlePrefix, articleEnd = "article:", "article;"

// ConversationID is a conversation's external id.
func ConversationID(createdAt int64, id string) string {
	return fmt.Sprintf("%s%010d:%s", convPrefix, max(createdAt, 0), id)
}

func secondPrefix(sec int64) string { return fmt.Sprintf("%s%010d:", convPrefix, max(sec, 0)) }

// ArticleID is an article's external id.
func ArticleID(id string) string { return articlePrefix + id }

// The cursor between batches and runs.
type cursorState struct {
	// Since is the newest conversation update read, Unix seconds;
	// ArticlesSince the newest article update.
	Since         int64 `json:"since,omitempty"`
	ArticlesSince int64 `json:"articles_since,omitempty"`
	// Prune is when the last prune of conversations ran and what it left
	// out.
	Prune connector.PruneState `json:"prune"`
	// LastFull is Prune.Last as cursors before prune_hours kept it; it is
	// read once and moved there.
	LastFull int64 `json:"last_full,omitempty"`
	// PruneFailed says what this prune left out.
	PruneFailed []string `json:"prune_failed,omitempty"`
	// Indexed says conversations were read before, so an empty listing is
	// suspicious rather than a reason to remove them all.
	Indexed bool `json:"indexed,omitempty"`
	// Fresh: this run reads every conversation anyway, so it needs no
	// reconciling listing.
	Fresh bool `json:"fresh,omitempty"`
	// Recent holds the update time of each conversation read in the last
	// overlap before Since, so the next run's overlap skips those unchanged.
	Recent map[string]int64 `json:"recent,omitempty"`
	// Teams are the team groups last reported, so a deleted team's group
	// is emptied.
	Teams []string `json:"teams,omitempty"`
	// Admins are the teammate groups last reported.
	Admins []string `json:"admins,omitempty"`
	// Mode is the conversation_access the indexed conversations carry.
	Mode string `json:"mode,omitempty"`
	// Articles are the article ids indexed, so one missing from a listing
	// is read before it is removed.
	Articles []string `json:"articles,omitempty"`

	// The run in progress.
	Started int64 `json:"started,omitempty"`
	// Phase is "" (between runs), "conversations", "reconcile" or "articles".
	Phase  string `json:"phase,omitempty"`
	Full   bool   `json:"full,omitempty"`
	Window int64  `json:"window,omitempty"`
	Next   string `json:"next,omitempty"`
	Newest int64  `json:"newest,omitempty"`
	// Reconciling: the lower bound of the next range removed, and the ids
	// of the second at the last page's end, which the next page continues.
	From  string   `json:"from,omitempty"`
	Carry []string `json:"carry,omitempty"`
	// SkipSec is a second left out of this reconcile (too many to carry).
	SkipSec int64 `json:"skip_sec,omitempty"`
	// Articles: the page and the ids seen so far.
	Page int      `json:"page,omitempty"`
	Keep []string `json:"keep,omitempty"`
}

// NextBatch implements connector.Connector.
func (c *Connector) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	var st cursorState
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			return connector.Batch{}, fmt.Errorf("intercom: bad cursor: %w", err)
		}
	}
	if st.Phase != "" && st.Started != 0 && c.now().Sub(time.Unix(st.Started, 0)) > connutil.MaxRunAge {
		c.log.Warn("intercom: a run went on too long; starting again")
		st.Phase = ""
	}
	var events []connector.Event
	var err error
	switch st.Phase {
	case "":
		events, err = c.start(ctx, &st)
	case "conversations":
		events, err = c.changed(ctx, &st)
	case "reconcile":
		events, err = c.reconcileStep(ctx, &st)
	case "articles":
		events, err = c.articleStep(ctx, &st)
	default:
		return connector.Batch{}, fmt.Errorf("intercom: bad cursor phase %q", st.Phase)
	}
	if err != nil {
		return connector.Batch{}, err
	}
	b, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(b), More: st.Phase != ""}, nil
}

// start begins a run with the teammates and teams.
func (c *Connector) start(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	c.teamMu.Lock()
	c.team = nil
	c.teamMu.Unlock()
	r, err := c.roster(ctx)
	if err != nil {
		return nil, err
	}
	var everyone []string
	people := map[string]string{}
	for _, a := range r.admins {
		if a.email != "" {
			everyone = append(everyone, a.email)
			people[a.email] = a.name
		}
	}
	sort.Strings(everyone)
	events := []connector.Event{connector.Group{Group: WorkspaceGroup(r.app), Members: everyone}}
	teamIDs := make([]string, 0, len(r.teams))
	for id := range r.teams {
		teamIDs = append(teamIDs, id)
	}
	sort.Strings(teamIDs)
	reported := map[string]bool{}
	if c.assigned {
		for _, id := range teamIDs {
			reported[id] = true
			members := []string{}
			for _, a := range r.teamAdmins[id] {
				if e := r.admins[a].email; e != "" {
					members = append(members, e)
				}
			}
			sort.Strings(members)
			events = append(events, connector.Group{Group: TeamGroup(r.app, id), Members: members})
		}
	}
	for _, id := range st.Teams {
		if !reported[id] {
			events = append(events, connector.Group{Group: TeamGroup(r.app, id)})
		}
	}
	st.Teams = st.Teams[:0]
	for _, id := range teamIDs {
		if reported[id] {
			st.Teams = append(st.Teams, id)
		}
	}
	adminIDs := make([]string, 0, len(r.admins))
	for id := range r.admins {
		adminIDs = append(adminIDs, id)
	}
	sort.Strings(adminIDs)
	listed := map[string]bool{}
	if c.assigned {
		for _, id := range adminIDs {
			listed[id] = true
			members := []string{}
			if e := r.admins[id].email; e != "" {
				members = append(members, e)
			}
			events = append(events, connector.Group{Group: AdminGroup(r.app, id), Members: members})
		}
	}
	for _, id := range st.Admins {
		if !listed[id] {
			events = append(events, connector.Group{Group: AdminGroup(r.app, id)})
		}
	}
	st.Admins = st.Admins[:0]
	for _, id := range adminIDs {
		if listed[id] {
			st.Admins = append(st.Admins, id)
		}
	}
	mode := "workspace"
	if c.assigned {
		mode = "assigned"
	}
	if st.Mode != mode {
		if st.Mode != "" {
			// Indexed conversations carry the old mode's ACL; read them all
			// again.
			c.log.Info("intercom: conversation_access changed; reading every conversation again", "from", st.Mode, "to", mode)
		}
		// Going to "assigned" narrows who may read them, so they are
		// hidden until read again. That holds too for a cursor with no
		// mode: a new source, which has nothing to hide, or one started
		// over (its config changed), whose conversations may carry the
		// wider ACL of an earlier config.
		if mode == "assigned" {
			events = append(events, connector.RetainRange{From: convPrefix, To: convEnd})
		}
		st.Since, st.Recent, st.Mode = 0, nil, mode
	}
	if !c.conversations {
		events = append(events, connector.RetainRange{From: convPrefix, To: convEnd})
		st.Since, st.Recent, st.Indexed = 0, nil, false
	}
	if !c.articles {
		events = append(events, connector.RetainRange{From: articlePrefix, To: articleEnd})
		st.ArticlesSince, st.Articles = 0, nil
	}
	emails := make([]string, 0, len(people))
	for e := range people {
		emails = append(emails, e)
	}
	sort.Strings(emails)
	for _, e := range emails {
		if people[e] != "" {
			events = append(events, connector.Person{Email: e, Name: people[e]})
		}
	}
	st.Started = c.now().Unix()
	if st.LastFull != 0 && st.Prune.Last == 0 && st.Prune.Tried == 0 {
		st.Prune.Last, st.Prune.Tried = st.LastFull, st.LastFull
	}
	st.LastFull = 0
	st.Full = st.Prune.Due(c.now(), c.prune)
	st.PruneFailed = nil
	st.Next, st.Newest, st.Window = "", 0, 0
	st.From, st.Carry, st.SkipSec, st.Page, st.Keep = convPrefix, nil, 0, 1, nil
	st.Fresh = st.Since == 0
	if st.Since > 0 {
		st.Window = st.Since - int64(connutil.Overlap/time.Second)
	}
	c.advance(st, "")
	return events, nil
}

// advance moves to the phase after from, or ends the run.
func (c *Connector) advance(st *cursorState, from string) {
	order := []string{"conversations", "reconcile", "articles"}
	i := 0
	for j, p := range order {
		if p == from {
			i = j + 1
		}
	}
	for ; i < len(order); i++ {
		switch order[i] {
		case "conversations":
			if !c.conversations {
				continue
			}
		case "reconcile":
			if !c.conversations || !st.Full || st.Fresh {
				continue
			}
			st.Next, st.From, st.Carry, st.SkipSec = "", convPrefix, nil, 0
		case "articles":
			if !c.articles {
				continue
			}
			st.Page, st.Keep = 1, nil
		}
		st.Phase, st.Newest = order[i], 0
		return
	}
	if st.Full {
		st.Prune.Finish(c.now(), st.PruneFailed)
		st.PruneFailed = nil
	}
	st.Phase, st.Started, st.Full, st.Fresh, st.Next, st.Window, st.Newest = "", 0, false, false, "", 0, 0
	st.From, st.Carry, st.SkipSec, st.Page, st.Keep = "", nil, 0, 0, nil
}

// The API's shapes, as far as the connector reads them.

type author struct {
	Type  string `json:"type"`
	ID    string `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type part struct {
	PartType  string `json:"part_type"`
	Body      string `json:"body"`
	CreatedAt int64  `json:"created_at"`
	Author    author `json:"author"`
}

type conversation struct {
	ID        string `json:"id"`
	CreatedAt int64  `json:"created_at"`
	UpdatedAt int64  `json:"updated_at"`
	Title     string `json:"title"`
	State     string `json:"state"`
	Source    struct {
		Subject string `json:"subject"`
		Body    string `json:"body"`
		Author  author `json:"author"`
	} `json:"source"`
	AdminAssignee flexID `json:"admin_assignee_id"`
	TeamAssignee  flexID `json:"team_assignee_id"`
	Parts         struct {
		Parts []part `json:"conversation_parts"`
	} `json:"conversation_parts"`
}

// flexID reads an id Intercom sends as a number or a string; 0, "" and null
// mean none.
type flexID string

func (f *flexID) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "null" || s == "0" {
		s = ""
	}
	*f = flexID(s)
	return nil
}

type searchResult struct {
	Conversations []conversation `json:"conversations"`
	Pages         struct {
		Next *struct {
			StartingAfter string `json:"starting_after"`
		} `json:"next"`
	} `json:"pages"`
}

// search runs one page of a conversation search.
func (c *Connector) search(ctx context.Context, query map[string]any, sortField, after string) (searchResult, error) {
	body := map[string]any{
		"query":      query,
		"sort":       map[string]any{"field": sortField, "order": "ascending"},
		"pagination": map[string]any{"per_page": c.perPage},
	}
	if after != "" {
		body["pagination"].(map[string]any)["starting_after"] = after
	}
	var res searchResult
	err := c.do(ctx, http.MethodPost, "conversations/search", body, &res)
	return res, err
}

func since(field string, t int64) map[string]any {
	return map[string]any{"field": field, "operator": ">", "value": max(t, 0)}
}

// changed reads one page of conversations updated since the last run, and
// each of them in full. It pages by update time, not by cursor: a
// conversation updated meanwhile moves to the end of the listing instead of
// shifting an unread one onto a page already read.
func (c *Connector) changed(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	r, err := c.roster(ctx)
	if err != nil {
		return nil, err
	}
	// ">" is strict; reach one second back so the window's own second is
	// read again.
	res, err := c.search(ctx, since("updated_at", st.Window-1), "updated_at", st.Next)
	if err != nil {
		return nil, err
	}
	var events []connector.Event
	for _, sc := range res.Conversations {
		if sc.UpdatedAt > st.Newest {
			st.Newest = sc.UpdatedAt
		}
		if t, ok := st.Recent[sc.ID]; ok && t == sc.UpdatedAt {
			continue // read last run, unchanged since
		}
		conv, err := c.conversation(ctx, sc.ID)
		if errors.Is(err, connector.ErrGone) {
			// Listed, then deleted or out of the token's reach before it
			// was read: remove it now rather than at the next reconcile.
			events = append(events, connector.Delete{ExternalID: ConversationID(sc.CreatedAt, sc.ID)})
			continue
		}
		if err != nil {
			return nil, err
		}
		events = append(events, connector.Upsert{Doc: c.conversationDoc(r, conv)})
		st.Indexed = true
		if st.Recent == nil {
			st.Recent = map[string]int64{}
		}
		st.Recent[conv.ID] = conv.UpdatedAt
	}
	if res.Pages.Next == nil || len(res.Conversations) == 0 {
		if st.Newest > st.Since {
			st.Since = st.Newest
		}
		// Only what the next run's overlap reaches needs remembering.
		floor := st.Since - int64(connutil.Overlap/time.Second)
		for id, t := range st.Recent {
			if t < floor {
				delete(st.Recent, id)
			}
		}
		c.advance(st, "conversations")
		return events, nil
	}
	last := res.Conversations[len(res.Conversations)-1].UpdatedAt
	// Nothing below the window is asked for again this run, and the next
	// run reaches back only from Since, which is past the window.
	for id, t := range st.Recent {
		if t < st.Window-int64(connutil.Overlap/time.Second)-1 {
			delete(st.Recent, id)
		}
	}
	if last > st.Window {
		st.Window, st.Next = last, ""
	} else {
		st.Next = res.Pages.Next.StartingAfter // a page of one second; page on
	}
	return events, nil
}

// reconcileStep lists one page of every conversation by creation time and
// removes, in the range of ids that page covers, those no longer listed.
func (c *Connector) reconcileStep(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	res, err := c.search(ctx, since("created_at", 0), "created_at", st.Next)
	if err != nil {
		return nil, err
	}
	if st.From == convPrefix && st.Next == "" && len(res.Conversations) == 0 && st.Indexed {
		// More likely a token that lost access than a workspace emptied:
		// remove nothing, and go on with the rest of the run.
		c.log.Warn("intercom: no conversations are listed; removing none this run (check the token's access)")
		st.PruneFailed = append(st.PruneFailed, "no conversations were listed, though some were indexed; removed none (check the token's access)")
		c.advance(st, "reconcile")
		return nil, nil
	}
	ids := append([]string(nil), st.Carry...)
	for _, sc := range res.Conversations {
		if st.SkipSec != 0 && sc.CreatedAt == st.SkipSec {
			continue
		}
		ids = append(ids, ConversationID(sc.CreatedAt, sc.ID))
	}
	if res.Pages.Next == nil || len(res.Conversations) == 0 {
		events := retainRange(st.From, convEnd, ids)
		c.advance(st, "reconcile")
		return events, nil
	}
	st.Next = res.Pages.Next.StartingAfter
	b := res.Conversations[len(res.Conversations)-1].CreatedAt
	if st.SkipSec != 0 && b == st.SkipSec {
		return nil, nil // still inside a second left out of this run
	}
	st.SkipSec = 0
	// This page ends inside its last second, which the next page may
	// continue: remove up to that second, and carry its ids.
	cut := secondPrefix(b)
	var keep, carry []string
	for _, id := range ids {
		if id < cut {
			keep = append(keep, id)
		} else {
			carry = append(carry, id)
		}
	}
	events := retainRange(st.From, cut, keep)
	if len(carry) > maxCarry {
		// One second holds too many to carry (a bulk import). Leave that
		// second out of this run: the next range starts after it, and its
		// pages are passed over.
		c.log.Warn("intercom: too many conversations created in one second to reconcile this run", "second", b)
		st.PruneFailed = append(st.PruneFailed, fmt.Sprintf("too many conversations created in the second %d to prune them this run", b))
		st.From, st.Carry, st.SkipSec = secondPrefix(b+1), nil, b
		return events, nil
	}
	st.From, st.Carry = cut, carry
	return events, nil
}

// retainRange removes what [from, to) holds beyond keep; an empty range
// (a page within one second) removes nothing.
func retainRange(from, to string, keep []string) []connector.Event {
	if from >= to {
		return nil
	}
	return []connector.Event{connector.RetainRange{From: from, To: to, Keep: keep}}
}

// conversation reads one conversation with its newest 500 parts as text.
func (c *Connector) conversation(ctx context.Context, id string) (conversation, error) {
	var conv conversation
	err := c.do(ctx, http.MethodGet, "conversations/"+url.PathEscape(id)+"?display_as=plaintext", nil, &conv)
	return conv, err
}

func (c *Connector) conversationACL(r *roster, conv conversation) []string {
	if !c.assigned {
		return []string{WorkspaceGroup(r.app)}
	}
	var out []string
	if t := string(conv.TeamAssignee); t != "" {
		out = append(out, TeamGroup(r.app, t))
	}
	if a := string(conv.AdminAssignee); a != "" {
		out = append(out, AdminGroup(r.app, a))
	}
	if len(out) == 0 {
		// Unassigned. A conversation assigned to a teammate Quarry cannot
		// match is in that teammate's group, which has no members: nobody
		// reads it, rather than everybody.
		out = append(out, WorkspaceGroup(r.app))
	}
	return out
}

func (c *Connector) conversationDoc(r *roster, conv conversation) connector.Document {
	var b strings.Builder
	who := authorName(conv.Source.Author)
	fmt.Fprintf(&b, "Intercom conversation with %s, started %s", orDefault(who, "a customer"), day(conv.CreatedAt))
	if conv.State != "" {
		fmt.Fprintf(&b, ", %s", conv.State)
	}
	if a := string(conv.AdminAssignee); a != "" && r.admins[a].name != "" {
		fmt.Fprintf(&b, ", assigned to %s", r.admins[a].name)
	}
	if t := string(conv.TeamAssignee); t != "" && r.teams[t] != "" {
		fmt.Fprintf(&b, ", team %s", r.teams[t])
	}
	b.WriteString(".")
	first := text(conv.Source.Body)
	if s := strings.TrimSpace(conv.Source.Subject); s != "" {
		b.WriteString("\n\nSubject: " + text(s))
	}
	if first != "" {
		fmt.Fprintf(&b, "\n\n%s:\n%s", orDefault(who, "Customer"), first)
	}
	for _, p := range conv.Parts.Parts {
		body := text(p.Body)
		if body == "" {
			continue
		}
		label := orDefault(authorName(p.Author), "Someone")
		if p.PartType == "note" {
			label += " (internal note)"
		}
		fmt.Fprintf(&b, "\n\n%s on %s:\n%s", label, day(p.CreatedAt), body)
	}
	title := strings.TrimSpace(text(conv.Title))
	if title == "" {
		title = strings.TrimSpace(text(conv.Source.Subject))
	}
	if title == "" {
		title, _, _ = strings.Cut(first, "\n")
		title = shorten(title, 80)
	}
	if title == "" {
		title = "Conversation " + conv.ID
	}
	return connector.Document{
		ExternalID: ConversationID(conv.CreatedAt, conv.ID),
		Title:      title,
		Text:       b.String(),
		URL:        c.app + "a/inbox/" + url.PathEscape(r.app) + "/inbox/conversation/" + url.PathEscape(conv.ID),
		Author:     who,
		UpdatedAt:  conv.UpdatedAt,
		ACL:        c.conversationACL(r, conv),
	}
}

func authorName(a author) string {
	if n := strings.TrimSpace(a.Name); n != "" {
		return n
	}
	return strings.TrimSpace(a.Email)
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func day(unix int64) string { return time.Unix(unix, 0).UTC().Format("2006-01-02") }

// shorten cuts s to at most n characters, after a word when it has a space
// to cut at.
func shorten(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	cut := string(r[:n])
	if i := strings.LastIndex(cut, " "); i > 0 {
		cut = cut[:i]
	}
	return strings.TrimSpace(cut) + "…"
}

// markup matches a body that is HTML: Intercom wraps those in an element.
// Conversations are asked for as plain text, where "<" is just a character,
// as in "Bob <bob@example.com>".
var markup = regexp.MustCompile(`(?i)^<(!doctype|html|body|p|div|h[1-6]|ul|ol|li|pre|blockquote|table|img|br|hr|a|b|i|em|strong|span|code)[\s/>]`)

// text turns a conversation's body or title, HTML or plain, into plain text.
func text(s string) string {
	s = strings.TrimSpace(s)
	if markup.MatchString(s) {
		return strings.TrimSpace(parse.HTML(s))
	}
	return html.UnescapeString(s)
}

type article struct {
	ID        flexID `json:"id"`
	Title     string `json:"title"`
	Body      string `json:"body"`
	State     string `json:"state"`
	URL       string `json:"url"`
	AuthorID  flexID `json:"author_id"`
	UpdatedAt int64  `json:"updated_at"`
}

type articleList struct {
	Data  []article `json:"data"`
	Pages struct {
		Page       int `json:"page"`
		TotalPages int `json:"total_pages"`
	} `json:"pages"`
}

// articleStep reads one page of articles, those changed in full, and at the
// end removes articles that are gone.
func (c *Connector) articleStep(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	r, err := c.roster(ctx)
	if err != nil {
		return nil, err
	}
	var list articleList
	path := "articles?page=" + strconv.Itoa(st.Page) + "&per_page=" + strconv.Itoa(min(c.perPage, 50))
	if err := c.do(ctx, http.MethodGet, path, nil, &list); err != nil {
		return nil, err
	}
	floor := st.ArticlesSince - int64(connutil.Overlap/time.Second)
	var events []connector.Event
	for _, a := range list.Data {
		if a.ID == "" {
			continue
		}
		st.Keep = append(st.Keep, ArticleID(string(a.ID)))
		if a.UpdatedAt > st.Newest {
			st.Newest = a.UpdatedAt
		}
		if st.ArticlesSince > 0 && a.UpdatedAt < floor && !st.Full {
			continue
		}
		events = append(events, connector.Upsert{Doc: c.articleDoc(r, a)})
	}
	if len(list.Data) > 0 && list.Pages.Page < list.Pages.TotalPages {
		st.Page++
		return events, nil
	}
	// The listing is by update time and paged by number, so an article
	// edited or another deleted meanwhile can shift one past the pages read.
	// Before removing an article indexed before, read it directly.
	more, err := c.confirmArticles(ctx, r, st)
	if err != nil {
		return nil, err
	}
	events = append(events, more...)
	events = append(events, connector.RetainRange{From: articlePrefix, To: articleEnd, Keep: st.Keep})
	st.Articles = append([]string(nil), st.Keep...)
	sort.Strings(st.Articles)
	if st.Newest > st.ArticlesSince {
		st.ArticlesSince = st.Newest
	}
	st.Newest = 0
	c.advance(st, "articles")
	return events, nil
}

// maxConfirm caps the unlisted articles read one by one per run; the rest
// are kept until a later run.
const maxConfirm = 200

func (c *Connector) confirmArticles(ctx context.Context, r *roster, st *cursorState) ([]connector.Event, error) {
	listed := map[string]bool{}
	for _, id := range st.Keep {
		listed[id] = true
	}
	var events []connector.Event
	n := 0
	for _, id := range st.Articles {
		if listed[id] {
			continue
		}
		if n++; n > maxConfirm {
			st.Keep = append(st.Keep, id)
			continue
		}
		var a article
		err := c.do(ctx, http.MethodGet, "articles/"+url.PathEscape(strings.TrimPrefix(id, articlePrefix)), nil, &a)
		switch {
		case errors.Is(err, connector.ErrGone):
			continue // deleted
		case err != nil:
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.log.Warn("intercom: could not read an unlisted article; keeping it", "article", id, "error", err)
			st.Keep = append(st.Keep, id)
		case ArticleID(string(a.ID)) == id:
			st.Keep = append(st.Keep, id)
			events = append(events, connector.Upsert{Doc: c.articleDoc(r, a)})
		}
	}
	return events, nil
}

func (c *Connector) articleDoc(r *roster, a article) connector.Document {
	access := WorkspaceGroup(r.app)
	if a.State == "published" {
		access = acl.Public
	}
	return connector.Document{
		ExternalID: ArticleID(string(a.ID)),
		Title:      orDefault(strings.TrimSpace(a.Title), "Article "+string(a.ID)),
		Text:       strings.TrimSpace(parse.HTML(a.Body)),
		URL:        a.URL,
		Author:     r.admins[string(a.AuthorID)].name,
		UpdatedAt:  a.UpdatedAt,
		ACL:        []string{access},
	}
}

// Fetch implements connector.Fetcher.
func (c *Connector) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	r, err := c.roster(ctx)
	if err != nil {
		return connector.Document{}, err
	}
	if id, ok := strings.CutPrefix(externalID, articlePrefix); ok && id != "" {
		var a article
		if err := c.do(ctx, http.MethodGet, "articles/"+url.PathEscape(id), nil, &a); err != nil {
			return connector.Document{}, err
		}
		if string(a.ID) != id {
			return connector.Document{}, connector.ErrGone
		}
		return c.articleDoc(r, a), nil
	}
	rest, ok := strings.CutPrefix(externalID, convPrefix)
	created, id, ok2 := strings.Cut(rest, ":")
	if !ok || !ok2 || id == "" {
		return connector.Document{}, connector.ErrGone
	}
	conv, err := c.conversation(ctx, id)
	if err != nil {
		return connector.Document{}, err
	}
	if conv.ID != id || fmt.Sprintf("%010d", conv.CreatedAt) != created {
		return connector.Document{}, connector.ErrGone
	}
	return c.conversationDoc(r, conv), nil
}

// roster reads the workspace's id, teammates and teams, once per connector.
func (c *Connector) roster(ctx context.Context) (*roster, error) {
	c.teamMu.Lock()
	defer c.teamMu.Unlock()
	if c.team != nil {
		return c.team, nil
	}
	var me struct {
		App struct {
			IDCode string `json:"id_code"`
		} `json:"app"`
	}
	if err := c.do(ctx, http.MethodGet, "me", nil, &me); err != nil {
		return nil, fmt.Errorf("intercom: the token's workspace: %w", err)
	}
	if me.App.IDCode == "" {
		return nil, errors.New("intercom: the token's workspace has no id")
	}
	var admins struct {
		Admins []struct {
			ID    flexID `json:"id"`
			Name  string `json:"name"`
			Email string `json:"email"`
		} `json:"admins"`
	}
	if err := c.do(ctx, http.MethodGet, "admins", nil, &admins); err != nil {
		return nil, fmt.Errorf("intercom: teammates: %w", err)
	}
	r := &roster{app: me.App.IDCode, admins: map[string]admin{}, teams: map[string]string{}}
	for _, a := range admins.Admins {
		r.admins[string(a.ID)] = admin{name: strings.TrimSpace(a.Name), email: acl.NormalizeEmail(a.Email)}
	}
	var teams struct {
		Teams []struct {
			ID       flexID   `json:"id"`
			Name     string   `json:"name"`
			AdminIDs []flexID `json:"admin_ids"`
		} `json:"teams"`
	}
	if err := c.do(ctx, http.MethodGet, "teams", nil, &teams); err != nil {
		return nil, fmt.Errorf("intercom: teams: %w", err)
	}
	r.teamAdmins = map[string][]string{}
	for _, t := range teams.Teams {
		r.teams[string(t.ID)] = strings.TrimSpace(t.Name)
		for _, id := range t.AdminIDs {
			r.teamAdmins[string(t.ID)] = append(r.teamAdmins[string(t.ID)], string(id))
		}
	}
	c.team = r
	return r, nil
}

// errStatus is an API answer other than success.
type errStatus struct {
	code int
	body string
}

func (e *errStatus) Error() string {
	return fmt.Sprintf("intercom API returned %d: %.300s", e.code, e.body)
}

// do sends one API request and decodes the answer into out, waiting out
// rate limits (up to connutil.MaxWait) and retrying server errors a few times. A
// missing item is connector.ErrGone.
func (c *Connector) do(ctx context.Context, method, path string, body, out any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	backoff := time.Second
	for attempt := 1; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, c.api+path, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Intercom-Version", APIVersion)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if attempt < 4 {
				if err := c.sleep(ctx, backoff); err != nil {
					return err
				}
				backoff *= 2
				continue
			}
			return fmt.Errorf("intercom: %s: %w", path, err)
		}
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		var wait time.Duration
		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			if out == nil {
				return nil
			}
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("intercom: %s: %w", path, err)
			}
			return nil
		case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
			return connector.ErrGone
		case resp.StatusCode == http.StatusTooManyRequests:
			wait = time.Minute
			if s, err := strconv.ParseInt(resp.Header.Get("X-RateLimit-Reset"), 10, 64); err == nil {
				wait = time.Until(time.Unix(s, 0)) + time.Second
			} else if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
				wait = time.Duration(s) * time.Second
			}
		case resp.StatusCode >= 500 && attempt < 4:
			wait, backoff = backoff, backoff*2
		default:
			return fmt.Errorf("intercom: %s: %w", path, &errStatus{resp.StatusCode, string(data)})
		}
		r := connutil.Retry{Name: "intercom", Log: c.log, Sleep: c.sleep}
		if err := r.Wait(ctx, attempt, wait, &errStatus{resp.StatusCode, string(data)}, "status", resp.StatusCode); err != nil {
			return err
		}
	}
}
