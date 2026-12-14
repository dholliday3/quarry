// Package slack indexes Slack messages and threads from the channels the
// bot is in.
//
// Each thread (or standalone message) becomes one document, its root and
// replies in order, with external id "<channel id>/<root ts>".
// Permissions: a public channel is open to the workspace's full members
// (group:slack:<team id>:members, guests excluded); a private channel, read
// only when include_private is on, is open to its members
// (group:slack:<channel id>). People are matched by the email on their Slack
// profile, which needs the users:read.email scope.
//
// Config:
//
//	{"token": "xoxb-...", "include_private": true, "channels": ["general", "C123"],
//	 "lookback_days": 7, "max_history_days": 365, "api_base": "https://slack.com/api/"}
//
// token is the bot token (resolved from a secret reference by the caller);
// channels limits the run to those ids or names; api_base is honoured only
// when custom endpoints are allowed; signing_secret, for the Events API
// webhook, is read by the server, not the connector.
//
// A run is several batches: first the directory (people, channels and
// memberships), then one batch per channel. The cursor keeps, per channel,
// the newest message time and whether the channel was private when read.
// Each run re-reads a lookback window so replies to recent threads are seen,
// and ends each channel with RetainRange over that window, so deleted
// threads are removed; channels the bot left are removed whole. A channel
// whose privacy changed is read again in full, so every thread carries the
// new ACL; one made private has its threads removed in the directory batch,
// so none stays readable by the workspace until its own batch.
//
// Bot token scopes: channels:read, channels:history, users:read,
// users:read.email, and for private channels groups:read, groups:history.
package slack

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

	"github.com/slack-go/slack"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
)

// Kind is the source kind this package registers.
const Kind = "slack"

// DefaultAPI is Slack's Web API base.
const DefaultAPI = "https://slack.com/api/"

// Config is a slack source's config.
type Config struct {
	Token          string   `json:"token"`
	IncludePrivate bool     `json:"include_private"`
	Channels       []string `json:"channels"`
	APIBase        string   `json:"api_base"`
	LookbackDays   *int64   `json:"lookback_days"`
	MaxHistoryDays *int64   `json:"max_history_days"`
	// SigningSecret checks the Events API webhook; the server reads it.
	SigningSecret string `json:"signing_secret"`
}

// Connector reads one Slack workspace.
type Connector struct {
	cfg        Config
	lookback   int64
	maxHistory int64
	api        *slack.Client
	log        *slog.Logger
	// now is replaceable in tests.
	now func() time.Time

	// The workspace's id, URL and people, kept for Fetch so a live read
	// does not list every user each time.
	mu sync.Mutex
	ws *workspace
}

// workspace is what a thread's document needs besides the thread.
type workspace struct {
	teamID, teamURL string
	names           map[string]string
	at              time.Time
}

// workspaceTTL is how long Fetch trusts the workspace it read last.
const workspaceTTL = 10 * time.Minute

// New is the slack Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := connector.DecodeConfig(config, &cfg); err != nil {
		return nil, fmt.Errorf("slack source config: %w", err)
	}
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("slack source config: token is required")
	}
	base := cfg.APIBase
	if base != "" && !strings.HasSuffix(base, "/") {
		base += "/"
	}
	base, err := env.Endpoint(base, DefaultAPI)
	if err != nil {
		return nil, fmt.Errorf("slack source config: %w", err)
	}
	c := &Connector{cfg: cfg, lookback: 7, maxHistory: 365, log: env.Log, now: time.Now}
	if cfg.LookbackDays != nil {
		c.lookback = *cfg.LookbackDays
	}
	if cfg.MaxHistoryDays != nil {
		c.maxHistory = *cfg.MaxHistoryDays
	}
	if c.lookback < 0 || c.maxHistory <= 0 {
		return nil, errors.New("slack source config: lookback_days must be 0 or more and max_history_days more than 0")
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	httpClient := env.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	retry := slack.RetryConfig{
		MaxRetries:         4,
		RetryAfterDuration: 30 * time.Second,
		BackoffInitial:     250 * time.Millisecond,
		BackoffMax:         30 * time.Second,
		BackoffJitter:      100 * time.Millisecond,
	}
	retry.Handlers = append(slack.AllBuiltinRetryHandlers(retry), slack.NewServerErrorRetryHandler(retry))
	c.api = slack.New(cfg.Token,
		slack.OptionAPIURL(base),
		slack.OptionHTTPClient(httpClient),
		slack.OptionRetryConfig(retry),
	)
	return c, nil
}

// MembersGroup is the token of a workspace's full members.
func MembersGroup(teamID string) string { return acl.Group("slack", teamID+":members") }

// ChannelGroup is the token of a private channel's members.
func ChannelGroup(channelID string) string { return acl.Group("slack", channelID) }

type cursorState struct {
	// Latest is the newest message time read, per channel.
	Latest map[string]string `json:"latest,omitempty"`
	// Private is whether each channel was private when last read; a channel
	// that changed is read again whole with its new ACL.
	Private map[string]bool `json:"private,omitempty"`
	// Pending channels are still to read in this run.
	Pending []channel `json:"pending,omitempty"`
	// Facts from the directory batch the channel batches need.
	TeamID  string            `json:"team_id,omitempty"`
	TeamURL string            `json:"team_url,omitempty"`
	Names   map[string]string `json:"names,omitempty"`
}

type channel struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Private bool   `json:"private"`
}

var skipSubtypes = map[string]bool{
	"channel_join": true, "channel_leave": true, "channel_topic": true, "channel_purpose": true,
	"channel_name": true, "bot_add": true, "bot_remove": true,
}

// NextBatch reads the directory when a run starts, then one channel per batch.
func (c *Connector) NextBatch(ctx context.Context, cursor string) (connector.Batch, error) {
	var st cursorState
	if cursor != "" {
		if err := json.Unmarshal([]byte(cursor), &st); err != nil {
			c.log.Warn("ignoring an unreadable slack cursor; reading every channel again", "error", err)
			st = cursorState{}
		}
	}
	if st.Latest == nil {
		st.Latest = map[string]string{}
	}
	if st.Private == nil {
		st.Private = map[string]bool{}
	}
	var events []connector.Event
	var err error
	if len(st.Pending) == 0 {
		events, err = c.directory(ctx, &st)
	} else {
		ch := st.Pending[0]
		st.Pending = st.Pending[1:]
		events, err = c.channel(ctx, &st, ch)
	}
	if err != nil {
		return connector.Batch{}, err
	}
	out, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(out), More: len(st.Pending) > 0}, nil
}

func (c *Connector) wanted(ch slack.Channel) bool {
	if ch.IsPrivate && !c.cfg.IncludePrivate {
		return false
	}
	if len(c.cfg.Channels) == 0 {
		return true
	}
	for _, w := range c.cfg.Channels {
		if w == ch.ID || strings.TrimPrefix(w, "#") == ch.Name {
			return true
		}
	}
	return false
}

// people reads users.list: display names by user id, and the emails of
// active, non-bot people by user id.
type people struct {
	names  map[string]string
	emails map[string]string
	users  []slack.User
}

func (c *Connector) people(ctx context.Context) (people, error) {
	users, err := c.api.GetUsersContext(ctx, slack.GetUsersOptionLimit(200))
	if err != nil {
		return people{}, fmt.Errorf("slack users.list: %w", err)
	}
	p := people{names: map[string]string{}, emails: map[string]string{}, users: users}
	for _, u := range users {
		p.names[u.ID] = displayName(u)
		email := acl.NormalizeEmail(u.Profile.Email)
		if email == "" || u.Deleted || u.IsBot {
			continue
		}
		p.emails[u.ID] = email
	}
	return p, nil
}

func displayName(u slack.User) string {
	if u.Profile.RealName != "" {
		return u.Profile.RealName
	}
	if u.RealName != "" {
		return u.RealName
	}
	return u.Name
}

func (c *Connector) directory(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	auth, err := c.api.AuthTestContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("slack auth.test: %w", err)
	}
	st.TeamID, st.TeamURL = auth.TeamID, auth.URL
	ppl, err := c.people(ctx)
	if err != nil {
		return nil, err
	}
	st.Names = ppl.names
	c.keep(&workspace{teamID: auth.TeamID, teamURL: auth.URL, names: ppl.names})
	var events []connector.Event
	var full []string
	for _, u := range ppl.users {
		email, ok := ppl.emails[u.ID]
		if !ok {
			continue
		}
		events = append(events, connector.Person{Email: email, Name: displayName(u)})
		if !u.IsRestricted && !u.IsUltraRestricted {
			full = append(full, email)
		}
	}
	sort.Strings(full)
	events = append(events, connector.Group{Group: MembersGroup(st.TeamID), Members: full})

	types := []string{"public_channel"}
	if c.cfg.IncludePrivate {
		types = append(types, "private_channel")
	}
	var channels []slack.Channel
	for page := ""; ; {
		chs, next, err := c.api.GetConversationsContext(ctx, &slack.GetConversationsParameters{
			Types: types, ExcludeArchived: true, Limit: 200, Cursor: page,
		})
		if err != nil {
			return nil, fmt.Errorf("slack conversations.list: %w", err)
		}
		channels = append(channels, chs...)
		if next == "" {
			break
		}
		page = next
	}
	sort.Slice(channels, func(i, j int) bool { return channels[i].ID < channels[j].ID })

	st.Pending = nil
	kept := map[string]bool{}
	for _, ch := range channels {
		if !ch.IsMember || !c.wanted(ch) || kept[ch.ID] {
			continue
		}
		kept[ch.ID] = true
		if ch.IsPrivate {
			var members []string
			for page := ""; ; {
				ids, next, err := c.api.GetUsersInConversationContext(ctx, &slack.GetUsersInConversationParameters{
					ChannelID: ch.ID, Limit: 200, Cursor: page,
				})
				if err != nil {
					return nil, fmt.Errorf("slack conversations.members %s: %w", ch.ID, err)
				}
				for _, id := range ids {
					if e, ok := ppl.emails[id]; ok {
						members = append(members, e)
					}
				}
				if next == "" {
					break
				}
				page = next
			}
			sort.Strings(members)
			events = append(events, connector.Group{Group: ChannelGroup(ch.ID), Members: members})
			if was, known := st.Private[ch.ID]; known && !was {
				// Just made private: its threads are open to the workspace
				// until its own batch reads them again, so remove them now.
				events = append(events, connector.RetainRange{From: ch.ID + "/", To: ch.ID + "/~"})
			}
		} else if st.Private[ch.ID] {
			// Once private, now public: its old member group no longer
			// guards anything.
			events = append(events, connector.Group{Group: ChannelGroup(ch.ID)})
		}
		st.Pending = append(st.Pending, channel{ID: ch.ID, Name: ch.Name, Private: ch.IsPrivate})
	}
	// Channels no longer read (left, archived, deleted, now private while
	// private channels are off, or filtered out): drop what came from them.
	var gone []string
	for id := range st.Latest {
		if !kept[id] {
			gone = append(gone, id)
		}
	}
	for id := range st.Private {
		if _, ok := st.Latest[id]; !ok && !kept[id] {
			gone = append(gone, id)
		}
	}
	sort.Strings(gone)
	for _, id := range gone {
		if st.Private[id] {
			events = append(events, connector.Group{Group: ChannelGroup(id)})
		}
		delete(st.Latest, id)
		delete(st.Private, id)
		events = append(events, connector.RetainRange{From: id + "/", To: id + "/~"})
	}
	return events, nil
}

func (c *Connector) channel(ctx context.Context, st *cursorState, ch channel) ([]connector.Event, error) {
	now := c.now().Unix()
	floor := now - c.maxHistory*86400
	oldest := floor
	latest, seen := st.Latest[ch.ID]
	wasPrivate, known := st.Private[ch.ID]
	// Read the whole channel the first time and when its privacy changed;
	// otherwise only the lookback window before the newest message.
	full := !seen || !known || wasPrivate != ch.Private
	if !full {
		if l, ok := tsSecs(latest); ok {
			oldest = max(l-c.lookback*86400, floor)
		}
	}
	var messages []slack.Message
	for page := ""; ; {
		h, err := c.api.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{
			ChannelID: ch.ID, Oldest: strconv.FormatInt(oldest, 10), Inclusive: true, Limit: 200, Cursor: page,
		})
		if err != nil {
			return nil, fmt.Errorf("slack conversations.history %s: %w", ch.ID, err)
		}
		messages = append(messages, h.Messages...)
		if h.ResponseMetaData.NextCursor == "" {
			break
		}
		page = h.ResponseMetaData.NextCursor
	}
	sort.Slice(messages, func(i, j int) bool { return tsLess(messages[i].Timestamp, messages[j].Timestamp) })

	var events []connector.Event
	var keep []string
	newest := latest
	for _, m := range messages {
		if !isRoot(m) {
			continue
		}
		thread := []slack.Message{m}
		if m.ReplyCount > 0 {
			replies, err := c.replies(ctx, ch.ID, m.Timestamp)
			if err != nil {
				return nil, err
			}
			if len(replies) > 0 {
				thread = replies
			}
		}
		doc, last, ok := c.document(ch, st, thread)
		if !ok {
			continue
		}
		if newest == "" || tsLess(newest, last) {
			newest = last
		}
		events = append(events, connector.Upsert{Doc: doc})
		keep = append(keep, doc.ExternalID)
	}
	// Every thread that started in the window was just read, so one that
	// is missing was deleted. A full read covers the whole channel, threads
	// older than max_history_days included: those could not be read again
	// with the channel's current ACL, so they go.
	from := fmt.Sprintf("%s/%d", ch.ID, oldest)
	if full {
		from = ch.ID + "/"
	}
	events = append(events, connector.RetainRange{From: from, To: ch.ID + "/~", Keep: keep})
	// Remember the channel even when it is empty, so its removal is seen.
	if newest == "" {
		newest = fmt.Sprintf("%d.000000", oldest)
	}
	st.Latest[ch.ID] = newest
	st.Private[ch.ID] = ch.Private
	return events, nil
}

func (c *Connector) replies(ctx context.Context, channelID, ts string) ([]slack.Message, error) {
	var out []slack.Message
	for page := ""; ; {
		msgs, _, next, err := c.api.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{
			ChannelID: channelID, Timestamp: ts, Limit: 200, Cursor: page,
		})
		if err != nil {
			return nil, fmt.Errorf("slack conversations.replies %s %s: %w", channelID, ts, err)
		}
		out = append(out, msgs...)
		if next == "" {
			return out, nil
		}
		page = next
	}
}

// document builds a thread's document; ok is false when nothing in it is
// worth indexing. last is the newest message time in the thread.
func (c *Connector) document(ch channel, st *cursorState, thread []slack.Message) (doc connector.Document, last string, ok bool) {
	var msgs []slack.Message
	for _, r := range thread {
		if !skipSubtypes[r.SubType] {
			msgs = append(msgs, r)
		}
	}
	if len(msgs) == 0 {
		return connector.Document{}, "", false
	}
	root, first := thread[0], msgs[0]
	lines := make([]string, len(msgs))
	last = root.Timestamp
	for i, r := range msgs {
		who, ok := st.Names[r.User]
		if !ok || r.User == "" {
			who = "someone"
		}
		lines[i] = who + ": " + render(r.Text, st.Names)
		if tsLess(last, r.Timestamp) {
			last = r.Timestamp
		}
	}
	summary := []rune(render(first.Text, st.Names))
	if len(summary) > 80 {
		summary = summary[:80]
	}
	tokens := []string{MembersGroup(st.TeamID)}
	if ch.Private {
		tokens = []string{ChannelGroup(ch.ID)}
	}
	updated, _ := tsSecs(last)
	return connector.Document{
		ExternalID: ch.ID + "/" + root.Timestamp,
		Title:      strings.TrimSpace("#" + ch.Name + ": " + strings.TrimSpace(string(summary))),
		Text:       strings.Join(lines, "\n"),
		URL:        permalink(st.TeamURL, ch.ID, root.Timestamp),
		Author:     st.Names[first.User],
		UpdatedAt:  updated,
		ACL:        tokens,
	}, last, true
}

// Fetch reads one thread live, with its channel's current ACL. A thread
// that is gone, in a channel the bot left or no longer reads, is ErrGone.
func (c *Connector) Fetch(ctx context.Context, externalID string) (connector.Document, error) {
	channelID, ts, ok := strings.Cut(externalID, "/")
	if !ok || channelID == "" || ts == "" {
		return connector.Document{}, connector.ErrGone
	}
	info, err := c.api.GetConversationInfoContext(ctx, &slack.GetConversationInfoInput{ChannelID: channelID})
	if err != nil {
		if gone(err) {
			return connector.Document{}, connector.ErrGone
		}
		return connector.Document{}, fmt.Errorf("slack conversations.info %s: %w", channelID, err)
	}
	if !info.IsMember || info.IsArchived || !c.wanted(*info) {
		return connector.Document{}, connector.ErrGone
	}
	thread, err := c.replies(ctx, channelID, ts)
	if err != nil {
		if gone(err) {
			return connector.Document{}, connector.ErrGone
		}
		return connector.Document{}, err
	}
	if len(thread) == 0 || thread[0].Timestamp != ts || !isRoot(thread[0]) {
		return connector.Document{}, connector.ErrGone
	}
	ws, err := c.workspace(ctx)
	if err != nil {
		return connector.Document{}, err
	}
	st := &cursorState{TeamID: ws.teamID, TeamURL: ws.teamURL, Names: ws.names}
	doc, _, ok := c.document(channel{ID: info.ID, Name: info.Name, Private: info.IsPrivate}, st, thread)
	if !ok {
		return connector.Document{}, connector.ErrGone
	}
	return doc, nil
}

// workspace returns the workspace as read within workspaceTTL, reading it
// again when older. One read serves concurrent callers.
func (c *Connector) workspace(ctx context.Context) (*workspace, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ws != nil && c.now().Sub(c.ws.at) < workspaceTTL {
		return c.ws, nil
	}
	auth, err := c.api.AuthTestContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("slack auth.test: %w", err)
	}
	ppl, err := c.people(ctx)
	if err != nil {
		return nil, err
	}
	c.ws = &workspace{teamID: auth.TeamID, teamURL: auth.URL, names: ppl.names, at: c.now()}
	return c.ws, nil
}

// keep saves a workspace a sync just read, for Fetch.
func (c *Connector) keep(ws *workspace) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ws.at = c.now()
	c.ws = ws
}

// gone reports Slack errors that mean the item is not there for the bot.
func gone(err error) bool {
	var e slack.SlackErrorResponse
	if !errors.As(err, &e) {
		return false
	}
	switch e.Err {
	case "channel_not_found", "thread_not_found", "message_not_found", "not_in_channel", "is_archived":
		return true
	}
	return false
}

func isRoot(m slack.Message) bool {
	return !skipSubtypes[m.SubType] && (m.ThreadTimestamp == "" || m.ThreadTimestamp == m.Timestamp)
}

// render turns <@U123> into @Name and <url|label> into "label (url)".
func render(text string, names map[string]string) string {
	var b strings.Builder
	rest := text
	for {
		start := strings.IndexByte(rest, '<')
		if start < 0 {
			break
		}
		b.WriteString(rest[:start])
		end := strings.IndexByte(rest[start:], '>')
		if end < 0 {
			b.WriteString(rest[start:])
			return b.String()
		}
		inner := rest[start+1 : start+end]
		switch {
		case strings.HasPrefix(inner, "@"):
			id, _, _ := strings.Cut(inner[1:], "|")
			b.WriteByte('@')
			if n, ok := names[id]; ok {
				b.WriteString(n)
			} else {
				b.WriteString(id)
			}
		case strings.Contains(inner, "|"):
			url, label, _ := strings.Cut(inner, "|")
			b.WriteString(label + " (" + url + ")")
		default:
			b.WriteString(inner)
		}
		rest = rest[start+end+1:]
	}
	b.WriteString(rest)
	return b.String()
}

func tsSecs(ts string) (int64, bool) {
	sec, _, _ := strings.Cut(ts, ".")
	n, err := strconv.ParseInt(sec, 10, 64)
	return n, err == nil
}

func tsParts(ts string) (int64, int64) {
	sec, frac, ok := strings.Cut(ts, ".")
	if !ok {
		frac = "0"
	}
	a, _ := strconv.ParseInt(sec, 10, 64)
	b, _ := strconv.ParseInt(frac, 10, 64)
	return a, b
}

// tsLess compares Slack timestamps numerically.
func tsLess(a, b string) bool {
	as, af := tsParts(a)
	bs, bf := tsParts(b)
	return as < bs || (as == bs && af < bf)
}

func permalink(teamURL, channelID, ts string) string {
	if teamURL == "" {
		return ""
	}
	return strings.TrimRight(teamURL, "/") + "/archives/" + channelID + "/p" + strings.ReplaceAll(ts, ".", "")
}
