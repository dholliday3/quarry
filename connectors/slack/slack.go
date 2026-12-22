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
//	 "lookback_days": 7, "max_history_days": 365, "prune_hours": 168,
//	 "api_base": "https://slack.com/api/"}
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
// so none stays readable by the workspace until its own batch. A channel
// the bot can no longer read when its batch comes is passed over, and a run
// whose directory is more than half an hour old reads it again before going
// on, so memberships and privacy stay current however long the run takes.
//
// Every prune_hours (168 by default; 0 means every run) a channel is also
// pruned: its history older than the lookback window, back to
// max_history_days, is listed a few pages per batch, and each stretch
// listed in full ends with RetainRange over it, so threads deleted at
// Slack are removed and threads older than max_history_days dropped. Only
// a page with no cursor to go on ends a listing. Threads whose root was
// edited, or that got a reply, since the channel's last complete listing
// are read again on the way; one that cannot be read is left as it is and
// read at the next prune. Prunes come after the run's channel reads and
// spend at most PruneRunCalls API calls a run; what is left goes on in
// the next runs, so new messages keep coming in every sync interval. Each
// channel keeps its own schedule, first set at a point spread over the
// interval so channels do not all come due together. A channel whose
// listing fails (an error, a rate limit given up on, the bot removed
// meanwhile) keeps what is not yet listed, and its prune goes on from
// there after a backoff (an hour, doubling to the prune interval); the bot
// leaving a channel is seen in the directory batch, which removes the
// channel whole, never on a failed read. A prune taken up later than its
// run's directory checks the channel with conversations.info first.
//
// Bot token scopes: channels:read, channels:history, users:read,
// users:read.email, and for private channels groups:read, groups:history.
package slack

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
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

// DefaultPruneHours is how often a channel's history is pruned when
// neither the source nor the server says (connectors.slack.prune_hours).
const DefaultPruneHours = 168

// prunePages is how many pages of history one prune batch lists, so a
// large channel is pruned over several batches.
const prunePages = 5

// PruneRunCalls is how many Slack API calls (history pages, replies pages
// and channel checks) one run may spend on prunes, about two minutes at
// Slack's Tier 3 rate. A run that reaches it ends, keeping the prunes left
// in its cursor for the next runs, so new messages keep being read every
// sync interval however large the history to prune.
const PruneRunCalls = 100

// maxEmptyPages is how many history pages in a row may come back empty
// with a cursor to go on before a prune stops trusting the listing.
const maxEmptyPages = 20

// Config is a slack source's config.
type Config struct {
	Token          string   `json:"token"`
	IncludePrivate bool     `json:"include_private"`
	Channels       []string `json:"channels"`
	APIBase        string   `json:"api_base"`
	LookbackDays   *int64   `json:"lookback_days"`
	MaxHistoryDays *int64   `json:"max_history_days"`
	PruneHours     *int     `json:"prune_hours"`
	// SigningSecret checks the Events API webhook; the server reads it.
	SigningSecret string `json:"signing_secret"`
}

// Connector reads one Slack workspace.
type Connector struct {
	cfg        Config
	lookback   int64
	maxHistory int64
	// prune is how often each channel's whole history is listed.
	prune time.Duration
	// pruneCalls is PruneRunCalls; tests lower it.
	pruneCalls int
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

// directoryTTL is how long a run's channel batches trust its directory: two
// of the server's default sync intervals.
const directoryTTL = 30 * time.Minute

// New is the slack Factory.
func New(config json.RawMessage, env connector.Env) (connector.Connector, error) {
	var cfg Config
	if err := env.DecodeConfig(config, &cfg); err != nil {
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
	c := &Connector{cfg: cfg, lookback: 7, maxHistory: 365, log: env.Log, now: time.Now, pruneCalls: PruneRunCalls}
	if cfg.LookbackDays != nil {
		c.lookback = *cfg.LookbackDays
	}
	if cfg.MaxHistoryDays != nil {
		c.maxHistory = *cfg.MaxHistoryDays
	}
	if c.lookback < 0 || c.maxHistory <= 0 {
		return nil, errors.New("slack source config: lookback_days must be 0 or more and max_history_days more than 0")
	}
	if c.prune, err = env.PruneEvery(Kind, cfg.PruneHours, nil, DefaultPruneHours); err != nil {
		return nil, fmt.Errorf("slack source config: %w", err)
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
	// Directory is when the directory Pending came from was read (Unix).
	Directory int64 `json:"directory,omitempty"`
	// Checked is, per channel, when its last complete listing began (Unix):
	// a full read or a prune. Its next prune re-reads the threads changed
	// since.
	Checked map[string]int64 `json:"checked,omitempty"`
	// Sched is, per channel, when its prune schedule last started (Unix):
	// its next prune is due prune_hours after. A channel seen without one
	// gets a time spread over the interval (spread), so channels read
	// together, or all of them after an upgrade, do not come due together.
	Sched map[string]int64 `json:"sched,omitempty"`
	// Stale is, per channel, the time from which its next prune must re-read
	// changed threads although Checked is later: a re-read failed in its
	// last prune.
	Stale map[string]int64 `json:"stale,omitempty"`
	// Prunes are the channel prunes not finished yet. They outlive a run:
	// one that spends its Budget leaves the rest to the next runs.
	Prunes []pruneTask `json:"prunes,omitempty"`
	// Budget is how many API calls this run may still spend on prunes; 0
	// once the run has ended, so the next one starts with the directory.
	Budget int `json:"budget,omitempty"`
	// Pruned says this run pruned; PruneFailed names the channels whose
	// prune failed in it.
	Pruned      bool     `json:"pruned,omitempty"`
	PruneFailed []string `json:"prune_failed,omitempty"`
	// Prune is what the status page shows: Last is when the channel
	// checked longest ago was last listed in full.
	Prune connector.PruneState `json:"prune"`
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

// pruneTask is one channel's prune: history before Upper (a timestamp,
// exclusive) and at or after Floor is listed, from the newest down.
type pruneTask struct {
	Channel channel `json:"channel"`
	Upper   string  `json:"upper"`
	Floor   int64   `json:"floor"`
	// Page is a history cursor to go on from, when the last batch saw
	// only empty pages and so could not move Upper down.
	Page string `json:"page,omitempty"`
	// Empty counts history pages in a row that came back empty.
	Empty int `json:"empty,omitempty"`
	// Started is when the prune began; Since when the channel was last
	// listed in full (0: not known), so threads changed since are re-read.
	Started int64 `json:"started"`
	Since   int64 `json:"since,omitempty"`
	// Info is when the channel's privacy was last confirmed: by a run's
	// directory, or by conversations.info when a prune goes on later.
	Info int64 `json:"info,omitempty"`
	// RetryAt is when a prune whose listing failed is tried again (Unix),
	// after Fails failures in a row.
	RetryAt int64 `json:"retry_at,omitempty"`
	Fails   int   `json:"fails,omitempty"`
	// Reread says a thread's re-read failed: the next prune re-reads the
	// threads changed since this one's Since.
	Reread bool `json:"reread,omitempty"`
}

var skipSubtypes = map[string]bool{
	"channel_join": true, "channel_leave": true, "channel_topic": true, "channel_purpose": true,
	"channel_name": true, "bot_add": true, "bot_remove": true,
}

// NextBatch reads the directory when a run starts, and again when it is out
// of date, then one channel per batch.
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
	if st.Checked == nil {
		st.Checked = map[string]int64{}
	}
	if st.Sched == nil {
		st.Sched = map[string]int64{}
	}
	if st.Stale == nil {
		st.Stale = map[string]int64{}
	}
	var events []connector.Event
	var err error
	switch {
	case len(st.Pending) > 0 && c.now().Unix()-st.Directory >= int64(directoryTTL/time.Second):
		events, err = c.directory(ctx, &st)
	case len(st.Pending) > 0:
		ch := st.Pending[0]
		st.Pending = st.Pending[1:]
		events, err = c.channel(ctx, &st, ch)
	case c.pruning(&st):
		events, err = c.pruneStep(ctx, &st)
	default:
		events, err = c.directory(ctx, &st)
	}
	if err != nil {
		return connector.Batch{}, err
	}
	more := len(st.Pending) > 0 || c.pruning(&st)
	if !more {
		c.endRun(&st)
	}
	out, err := json.Marshal(st)
	if err != nil {
		return connector.Batch{}, err
	}
	return connector.Batch{Events: events, Cursor: string(out), More: more}, nil
}

// pruning says whether this run goes on with a prune: it has calls left
// to spend and a prune not waiting to be retried.
func (c *Connector) pruning(st *cursorState) bool {
	return st.Budget > 0 && c.nextPrune(st) >= 0
}

// nextPrune is the index of the first prune that may run now, or -1.
func (c *Connector) nextPrune(st *cursorState) int {
	now := c.now().Unix()
	for i, p := range st.Prunes {
		if p.RetryAt <= now {
			return i
		}
	}
	return -1
}

// spread is how far into the prune interval a channel's schedule is put
// when first seen, from a hash of its id, so channels spread evenly.
func (c *Connector) spread(id string) int64 {
	secs := int64(c.prune / time.Second)
	if secs <= 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return int64(h.Sum64() % uint64(secs))
}

// endRun records, for the status page, how far the channels' prunes go
// back and what failed in this run's. Prunes not finished stay for the
// next runs, which start with the directory.
func (c *Connector) endRun(st *cursorState) {
	st.Budget = 0
	now := c.now()
	var oldest int64
	for id := range st.Latest {
		t, ok := st.Checked[id]
		if !ok {
			oldest = 0
			break
		}
		if oldest == 0 || t < oldest {
			oldest = t
		}
	}
	if len(st.Latest) == 0 {
		oldest = now.Unix()
	}
	if st.Pruned || len(st.PruneFailed) > 0 {
		st.Prune.Scopes(now, oldest, st.PruneFailed)
	} else if oldest != 0 {
		st.Prune.Last = oldest
	}
	st.Pruned, st.PruneFailed = false, nil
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

// directory reads people, channels and memberships, and lists the channels
// to read: every one when a run starts, else those the run has not read yet
// and those whose privacy changed since it did.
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

	resumed, owed := len(st.Pending) > 0, map[string]bool{}
	for _, ch := range st.Pending {
		owed[ch.ID] = true
	}
	st.Pending, st.Pruned, st.PruneFailed = nil, false, nil
	st.Budget = c.pruneCalls
	kept := map[string]bool{}
	fresh := map[string]channel{}
	for _, ch := range channels {
		if !ch.IsMember || !c.wanted(ch) || kept[ch.ID] {
			continue
		}
		kept[ch.ID] = true
		fresh[ch.ID] = channel{ID: ch.ID, Name: ch.Name, Private: ch.IsPrivate}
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
		if was, read := st.Private[ch.ID]; resumed && read && was == ch.IsPrivate && !owed[ch.ID] {
			continue // read earlier in this run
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
		delete(st.Checked, id)
		delete(st.Sched, id)
		delete(st.Stale, id)
		events = append(events, connector.RetainRange{From: id + "/", To: id + "/~"})
	}
	// Prunes left by earlier runs go on with what the directory just said
	// of their channel; those of channels no longer read are dropped.
	now := c.now().Unix()
	prunes := st.Prunes[:0]
	for _, p := range st.Prunes {
		if ch, ok := fresh[p.Channel.ID]; ok {
			p.Channel, p.Info = ch, now
			prunes = append(prunes, p)
		}
	}
	st.Prunes = prunes
	st.Directory = now
	return events, nil
}

// channel reads one channel's window. One the bot can no longer read (it was
// removed, or the channel archived or deleted, since the directory) is left
// as it is: the next directory removes it whole.
func (c *Connector) channel(ctx context.Context, st *cursorState, ch channel) ([]connector.Event, error) {
	events, err := c.readChannel(ctx, st, ch)
	if err != nil && gone(err) {
		c.log.Warn("slack: passing over a channel the bot can no longer read", "channel", ch.ID, "error", err)
		return nil, nil
	}
	return events, err
}

func (c *Connector) readChannel(ctx context.Context, st *cursorState, ch channel) ([]connector.Event, error) {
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
			if threadGone(err) {
				continue // deleted since the history page: not kept below
			}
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
	_, scheduled := st.Sched[ch.ID]
	if !scheduled {
		// First seen (or first since upgrading): put its schedule somewhere
		// in the interval, so channels do not all come due together.
		st.Sched[ch.ID] = now - c.spread(ch.ID)
	}
	running := -1
	for i, p := range st.Prunes {
		if p.Channel.ID == ch.ID {
			running = i
		}
	}
	switch {
	case full:
		// A full read lists the whole channel: a prune in itself, and one
		// going on (with the old ACL) is no longer needed.
		st.Checked[ch.ID] = now
		delete(st.Stale, ch.ID)
		if scheduled {
			st.Sched[ch.ID] = now
		}
		if running >= 0 {
			st.Prunes = append(st.Prunes[:running], st.Prunes[running+1:]...)
		}
	case running >= 0:
		// Its prune goes on from where an earlier run stopped.
	case c.now().Sub(time.Unix(st.Sched[ch.ID], 0)) >= c.prune:
		// The window was just read; the prune lists what is older.
		since := st.Checked[ch.ID]
		if s, ok := st.Stale[ch.ID]; ok && s < since {
			since = s
		}
		st.Prunes = append(st.Prunes, pruneTask{Channel: ch, Upper: strconv.FormatInt(oldest, 10), Floor: floor,
			Started: now, Since: since, Info: now})
		st.Pruned = true
	}
	return events, nil
}

// pruneStep lists a few pages of the first runnable prune's channel
// history, from the newest not yet listed down, and removes what that
// stretch no longer holds. A listing that fails removes nothing more from
// the channel: its prune keeps its place and is tried again after a
// backoff, so a failing channel is not listed again on every run.
func (c *Connector) pruneStep(ctx context.Context, st *cursorState) ([]connector.Event, error) {
	i := c.nextPrune(st)
	task := &st.Prunes[i]
	st.Pruned = true
	if c.now().Unix()-task.Info >= int64(workspaceTTL/time.Second) {
		// Taken up later than the run that read the directory (a restart,
		// a failed run): check the channel is still read, and as it was.
		ok, err := c.confirm(ctx, st, task)
		if err != nil {
			return c.pruneFailed(ctx, st, i, fmt.Errorf("conversations.info: %w", err))
		}
		if !ok {
			st.Prunes = append(st.Prunes[:i], st.Prunes[i+1:]...)
			return nil, nil
		}
	}
	ch := task.Channel
	var messages []slack.Message
	lowest, page, done, empty := "", task.Page, false, task.Empty
	for n := 0; n < prunePages && st.Budget > 0; n++ {
		st.Budget--
		h, err := c.api.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{
			ChannelID: ch.ID, Latest: task.Upper, Oldest: strconv.FormatInt(task.Floor, 10), Limit: 200, Cursor: page,
		})
		if err != nil {
			return c.pruneFailed(ctx, st, i, fmt.Errorf("conversations.history: %w", err))
		}
		messages = append(messages, h.Messages...)
		for _, m := range h.Messages {
			if lowest == "" || tsLess(m.Timestamp, lowest) {
				lowest = m.Timestamp
			}
		}
		next := h.ResponseMetaData.NextCursor
		if next == "" {
			// Only the end of the listing ends it; an empty page with a
			// cursor to go on is not the end.
			done = true
			break
		}
		if len(h.Messages) == 0 {
			empty++
		} else {
			empty = 0
		}
		if next == page || empty > maxEmptyPages {
			return c.pruneFailed(ctx, st, i, fmt.Errorf("conversations.history keeps returning empty pages without getting further"))
		}
		page = next
	}
	// Every message from lowest up to Upper was listed; at the end, every
	// message down to the floor, and below it nothing is kept.
	var events []connector.Event
	if done || lowest != "" {
		from := ch.ID + "/" + lowest
		if done {
			from = ch.ID + "/"
		}
		listing := connector.NewListing(from, ch.ID+"/"+task.Upper)
		for _, m := range messages {
			if !isRoot(m) || (m.ReplyCount == 0 && messageText(m, st.Names) == "") {
				continue // nothing to index, as in a channel's read
			}
			listing.Add(ch.ID + "/" + m.Timestamp)
			if !changedSince(m, task.Since) {
				continue
			}
			// Edited, or replied to, since the channel was last listed in
			// full: read again, as the lookback window no longer reaches it.
			// The listing is complete without it, so a thread that cannot be
			// read is left as it is and read again at the next prune.
			thread := []slack.Message{m}
			if m.ReplyCount > 0 {
				replies, err := c.pruneReplies(ctx, st, ch.ID, m.Timestamp)
				if err != nil {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					c.log.Warn("slack: could not read again a thread changed since the channel's last prune; it is read at the next prune",
						"channel", ch.ID, "thread", m.Timestamp, "error", err)
					task.Reread = true
					continue
				}
				if len(replies) > 0 {
					thread = replies
				}
			}
			if doc, _, ok := c.document(ch, st, thread); ok {
				events = append(events, connector.Upsert{Doc: doc})
			}
		}
		if ev := listing.Complete(); ev != nil && from < listing.To {
			events = append(events, ev)
		}
	}
	task.Fails, task.RetryAt = 0, 0
	switch {
	case done:
		st.Checked[ch.ID] = task.Started
		st.Sched[ch.ID] = task.Started
		if task.Reread {
			st.Stale[ch.ID] = task.Since
		} else {
			delete(st.Stale, ch.ID)
		}
		st.Prunes = append(st.Prunes[:i], st.Prunes[i+1:]...)
	case lowest != "":
		task.Upper, task.Page, task.Empty = lowest, "", 0
	default:
		// Only empty pages: go on from the cursor.
		task.Page, task.Empty = page, empty
	}
	return events, nil
}

// confirm checks with conversations.info that a prune's channel is still
// one this source reads, with the privacy its prune has; ok is false when
// the prune should be dropped (the next run's directory removes a channel
// no longer read, and reads again in full one whose privacy changed).
func (c *Connector) confirm(ctx context.Context, st *cursorState, task *pruneTask) (bool, error) {
	st.Budget--
	info, err := c.api.GetConversationInfoContext(ctx, &slack.GetConversationInfoInput{ChannelID: task.Channel.ID})
	if err != nil {
		if gone(err) {
			c.log.Info("slack: dropping the prune of a channel the bot can no longer read", "channel", task.Channel.ID)
			return false, nil
		}
		return false, err
	}
	if !info.IsMember || info.IsArchived || !c.wanted(*info) {
		c.log.Info("slack: dropping the prune of a channel no longer read", "channel", task.Channel.ID)
		return false, nil
	}
	if info.IsPrivate != task.Channel.Private {
		c.log.Info("slack: dropping the prune of a channel whose privacy changed; the next run reads it again in full",
			"channel", task.Channel.ID)
		return false, nil
	}
	task.Channel.Name, task.Info = info.Name, c.now().Unix()
	return true, nil
}

// pruneFailed leaves the i-th prune where it was, to be tried again after a
// backoff that doubles with each failure in a row (PruneRetry, then twice
// that, up to the prune interval). A cancelled run fails instead, and goes
// on from here next time.
func (c *Connector) pruneFailed(ctx context.Context, st *cursorState, i int, err error) ([]connector.Event, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	task := &st.Prunes[i]
	ch := task.Channel
	task.Fails++
	wait := connector.PruneRetry << min(task.Fails-1, 10)
	wait = min(wait, max(c.prune, connector.PruneRetry))
	task.RetryAt = c.now().Add(wait).Unix()
	c.log.Warn("slack: could not list a channel's history to prune it; removing nothing more from it until it is tried again",
		"channel", ch.ID, "retry_in", wait, "error", err)
	st.PruneFailed = append(st.PruneFailed, fmt.Sprintf("channel %s (#%s): %v", ch.ID, ch.Name, err))
	return nil, nil
}

// pruneReplies reads a thread for a prune, each page spending a call of
// the run's prune budget.
func (c *Connector) pruneReplies(ctx context.Context, st *cursorState, channelID, ts string) ([]slack.Message, error) {
	var out []slack.Message
	for page := ""; ; {
		st.Budget--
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

// changedSince says whether a thread's root was edited, or the thread got
// a reply, at or after since (Unix seconds; 0 means any time), less a
// minute for clocks.
func changedSince(m slack.Message, since int64) bool {
	var at int64
	if m.Edited != nil {
		at, _ = tsSecs(m.Edited.Timestamp)
	}
	if t, ok := tsSecs(m.LatestReply); ok && t > at {
		at = t
	}
	return at > 0 && at >= since-60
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
	root := thread[0]
	last = root.Timestamp
	var lines []string
	var author, first string // who wrote the first message with text, and it
	for _, m := range thread {
		if skipSubtypes[m.SubType] {
			continue
		}
		if tsLess(last, m.Timestamp) {
			last = m.Timestamp
		}
		text := messageText(m, st.Names)
		if text == "" {
			continue
		}
		who := sender(m, st.Names)
		if len(lines) == 0 {
			author, first = who, text
		}
		if who == "" {
			who = "someone"
		}
		lines = append(lines, who+": "+text)
	}
	if len(lines) == 0 {
		return connector.Document{}, "", false
	}
	summary := []rune(first)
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
		Author:     author,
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
	case "channel_not_found", "not_in_channel", "is_archived":
		return true
	}
	return threadGone(err)
}

// threadGone reports Slack errors that mean one thread is not there, though
// its channel is.
func threadGone(err error) bool {
	var e slack.SlackErrorResponse
	return errors.As(err, &e) && (e.Err == "thread_not_found" || e.Err == "message_not_found")
}

func isRoot(m slack.Message) bool {
	return !skipSubtypes[m.SubType] && (m.ThreadTimestamp == "" || m.ThreadTimestamp == m.Timestamp)
}

// sender names who sent a message: a person, or the app or bot as it signs
// itself; "" when nothing says.
func sender(m slack.Message, names map[string]string) string {
	switch {
	case names[m.User] != "":
		return names[m.User]
	case m.Username != "":
		return m.Username
	case m.BotProfile != nil:
		return m.BotProfile.Name
	}
	return ""
}

// messageText is a message as text. Many apps leave the text itself empty
// and send blocks or attachments, and a shared file may come with none:
// those are read instead.
func messageText(m slack.Message, names map[string]string) string {
	if text := strings.TrimSpace(render(m.Text, names)); text != "" {
		return text
	}
	var parts []string
	add := func(texts ...string) {
		for _, t := range texts {
			if t = strings.TrimSpace(render(t, names)); t != "" {
				parts = append(parts, t)
			}
		}
	}
	add(blockTexts(m.Blocks)...)
	for _, a := range m.Attachments {
		if a.IsShare || a.IsMsgUnfurl {
			continue // another message, maybe of a channel its readers can't open
		}
		n := len(parts)
		add(a.Pretext, a.Title, a.Text)
		for _, f := range a.Fields {
			add(strings.TrimSpace(f.Title + " " + f.Value))
		}
		add(blockTexts(a.Blocks)...)
		if len(parts) == n {
			add(a.Fallback)
		}
	}
	for _, f := range m.Files {
		add(cmp.Or(f.Title, f.Name))
	}
	return strings.Join(parts, "\n")
}

// blockTexts are the texts of a layout's headers and sections.
func blockTexts(blocks slack.Blocks) []string {
	var out []string
	text := func(objects ...*slack.TextBlockObject) {
		for _, o := range objects {
			if o != nil {
				out = append(out, o.Text)
			}
		}
	}
	for _, b := range blocks.BlockSet {
		switch b := b.(type) {
		case *slack.HeaderBlock:
			text(b.Text)
		case *slack.SectionBlock:
			text(b.Text)
			text(b.Fields...)
		}
	}
	return out
}

// unescape undoes the three characters Slack escapes in message text.
var unescape = strings.NewReplacer("&amp;", "&", "&lt;", "<", "&gt;", ">").Replace

// render turns <@U123> into @Name and <url|label> into "label (url)", and
// undoes Slack's escapes.
func render(text string, names map[string]string) string {
	var b strings.Builder
	rest := text
	for {
		start := strings.IndexByte(rest, '<')
		if start < 0 {
			break
		}
		b.WriteString(unescape(rest[:start]))
		end := strings.IndexByte(rest[start:], '>')
		if end < 0 {
			b.WriteString(unescape(rest[start:]))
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
			b.WriteString(unescape(label + " (" + url + ")"))
		default:
			b.WriteString(unescape(inner))
		}
		rest = rest[start+end+1:]
	}
	b.WriteString(unescape(rest))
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
