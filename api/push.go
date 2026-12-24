package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/engine"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// pushBody is POST /v1/sources/{id}/documents: the events a built-in
// connector produces, so a connector can run anywhere.
//
// events is an ordered list, applied exactly in the order sent. The keyed
// fields are a shorthand for one batch, applied in the documented order:
// people, groups, upsert, delete, retain_range, retain. A body uses one form
// or the other.
type pushBody struct {
	Events      []pushEvent          `json:"events"`
	People      []pushPerson         `json:"people"`
	Groups      []pushGroup          `json:"groups"`
	Upsert      []connector.Document `json:"upsert"`
	Delete      []string             `json:"delete"`
	RetainRange *pushRange           `json:"retain_range"`
	// Retain is every external id the source has now; nil when absent, so
	// an empty list (remove everything) is not mistaken for no list.
	Retain *[]string `json:"retain"`
}

// pushEvent is one event of the ordered form. type is upsert, delete,
// retain, retain_range, acl, group or person.
type pushEvent struct {
	Type       string              `json:"type"`
	Document   *connector.Document `json:"document,omitempty"`
	ExternalID string              `json:"external_id,omitempty"`
	Keep       *[]string           `json:"keep,omitempty"`
	From       string              `json:"from,omitempty"`
	To         string              `json:"to,omitempty"`
	Group      string              `json:"group,omitempty"`
	Members    []string            `json:"members,omitempty"`
	ACL        []string            `json:"acl,omitempty"`
	Email      string              `json:"email,omitempty"`
	Name       string              `json:"name,omitempty"`
}

type pushPerson struct {
	Email string `json:"email"`
	Name  string `json:"name"`
}

type pushGroup struct {
	Group   string   `json:"group"`
	Members []string `json:"members"`
}

type pushRange struct {
	From string    `json:"from"`
	To   string    `json:"to"`
	Keep *[]string `json:"keep"`
}

// Push lease timing: a push holds the source like a sync run does, so two
// writers never interleave their events. The lease is shorter than the wait
// for it, so a push after a server crashed during another succeeds.
const (
	pushLease     = 10 * time.Second
	pushRenew     = 2 * time.Second
	pushLeaseWait = 15 * time.Second
	// pushFinish bounds releasing the lease and recording the push.
	pushFinish = 10 * time.Second
)

func (b *pushBody) keyed() bool {
	return b.People != nil || b.Groups != nil || b.Upsert != nil || b.Delete != nil || b.RetainRange != nil || b.Retain != nil
}

// events validates the body and returns its events in order.
func (b *pushBody) events() ([]connector.Event, error) {
	var out []connector.Event
	if b.Events != nil {
		if b.keyed() {
			return nil, badRequest("send either events or the keyed fields (upsert, delete, ...), not both")
		}
		for i, e := range b.Events {
			ev, err := e.event()
			if err != nil {
				return nil, badRequest("events[%d]: %s", i, err.(*apiError).message)
			}
			out = append(out, ev)
		}
		return out, nil
	}
	for _, p := range b.People {
		ev, err := pushEvent{Type: "person", Email: p.Email, Name: p.Name}.event()
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	for _, g := range b.Groups {
		ev, err := pushEvent{Type: "group", Group: g.Group, Members: g.Members}.event()
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	for i := range b.Upsert {
		ev, err := pushEvent{Type: "upsert", Document: &b.Upsert[i]}.event()
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	for _, id := range b.Delete {
		ev, err := pushEvent{Type: "delete", ExternalID: id}.event()
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if r := b.RetainRange; r != nil {
		ev, err := pushEvent{Type: "retain_range", From: r.From, To: r.To, Keep: r.Keep}.event()
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if b.Retain != nil {
		out = append(out, connector.Retain{Keep: *b.Retain})
	}
	return out, nil
}

func (e pushEvent) event() (connector.Event, error) {
	switch e.Type {
	case "upsert":
		if e.Document == nil {
			return nil, badRequest("an upsert needs document")
		}
		d := *e.Document
		if strings.TrimSpace(d.ExternalID) == "" {
			return nil, badRequest("every document needs an external_id")
		}
		if d.File != nil && strings.TrimSpace(d.File.Name) == "" {
			return nil, badRequest("document %q: a file needs a name, whose extension says how to read it", d.ExternalID)
		}
		return connector.Upsert{Doc: d}, nil
	case "delete":
		if strings.TrimSpace(e.ExternalID) == "" {
			return nil, badRequest("a delete needs external_id")
		}
		return connector.Delete{ExternalID: e.ExternalID}, nil
	case "retain":
		if e.Keep == nil {
			return nil, badRequest("a retain needs keep, every external id the source has now")
		}
		return connector.Retain{Keep: *e.Keep}, nil
	case "retain_range":
		if e.Keep == nil {
			return nil, badRequest("a retain_range needs keep, every external id the source has in the range")
		}
		if e.To != "" && e.To <= e.From {
			return nil, badRequest("a retain_range needs from < to")
		}
		if hasNUL(e.From, e.To) {
			return nil, badRequest("a retain_range's from and to may not contain NUL bytes")
		}
		return connector.RetainRange{From: e.From, To: e.To, Keep: *e.Keep}, nil
	case "acl":
		if strings.TrimSpace(e.ExternalID) == "" {
			return nil, badRequest("an acl change needs external_id")
		}
		if len(acl.Normalize(e.ACL)) == 0 {
			return nil, badRequest("an acl change needs acl, naming someone")
		}
		return connector.SetACL{ExternalID: e.ExternalID, ACL: e.ACL}, nil
	case "group":
		if !acl.IsGroup(e.Group) {
			return nil, badRequest("group %q must be a group token, starting with \"group:\"", e.Group)
		}
		if hasNUL(e.Group) || hasNUL(e.Members...) {
			return nil, badRequest("group %q: a group and its members may not contain NUL bytes", e.Group)
		}
		members := make([]string, 0, len(e.Members))
		for _, m := range e.Members {
			if m = acl.NormalizeEmail(m); m != "" {
				members = append(members, m)
			}
		}
		return connector.Group{Group: e.Group, Members: members}, nil
	case "person":
		email := acl.NormalizeEmail(e.Email)
		if !strings.Contains(email, "@") {
			return nil, badRequest("a person needs email, an email address")
		}
		if hasNUL(email, e.Name) {
			return nil, badRequest("a person's email and name may not contain NUL bytes")
		}
		return connector.Person{Email: email, Name: strings.TrimSpace(e.Name)}, nil
	}
	return nil, badRequest("unknown event type %q; expected upsert, delete, retain, retain_range, acl, group or person", e.Type)
}

// onlyOwnGroups refuses membership of groups outside group:<source name>:.
// Membership counts whichever source reports it, so without this a connector
// token could let anyone read another source's documents.
func onlyOwnGroups(src model.Source, events []connector.Event) error {
	own := acl.Group(src.Name, "")
	for _, ev := range events {
		if g, ok := ev.(connector.Group); ok && !strings.HasPrefix(g.Group, own) {
			return newError(http.StatusForbidden, "forbidden", fmt.Sprintf(
				"a connector token may only set members of its own source's groups (%s...), not %q", own, g.Group))
		}
	}
	return nil
}

func (s *server) push(w http.ResponseWriter, r *http.Request, c *caller) error {
	id := r.PathValue("id")
	if c.kind == model.Connector && c.token.SourceID != id {
		return errForbidden
	}
	src, err := s.getSource(r.Context(), c.tenant, id)
	if err != nil {
		return err
	}
	if src.Kind != "push" {
		return badRequest("only push sources accept documents; this is a %s source", src.Kind)
	}
	var body pushBody
	if err := decode(r, &body, true); err != nil {
		return err
	}
	events, err := body.events()
	if err != nil {
		return err
	}
	if c.kind == model.Connector {
		if err := onlyOwnGroups(src, events); err != nil {
			return err
		}
	}
	for _, ev := range events {
		if g, ok := ev.(connector.Group); ok && !engine.MayDefineGroup(src, g.Group) {
			return newError(http.StatusForbidden, "group_not_owned",
				fmt.Sprintf("this source may not set members of %q; an admin can list its namespace in the source's group_namespaces", g.Group))
		}
	}

	ctx := r.Context()
	fence, err := s.takeLease(ctx, src.ID, "push:"+c.token.ID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go s.renewLease(ctx, cancel, fence)

	stats, runErr := s.Engine.Apply(ctx, fence, c.tenant, src.ID, events)
	if cause := context.Cause(ctx); errors.Is(cause, store.ErrFenced) {
		runErr = store.ErrFenced
	}
	// The push is recorded even if its context ended, but a database that
	// does not answer cannot hold the handler, and with it shutdown.
	fin, finCancel := context.WithTimeout(context.WithoutCancel(ctx), pushFinish)
	defer finCancel()
	if err := s.Engine.Store.EndSync(fin, fence, runErr); err != nil {
		s.Log.Warn("could not release a push source's lease; it lapses by itself", "source", src.ID, "error", err)
	}
	if errors.Is(runErr, store.ErrFenced) {
		return newError(http.StatusConflict, "busy", "another writer took over this source; send the events again")
	}
	if runErr != nil {
		return runErr
	}
	if err := s.Engine.Store.RecordPush(fin, src.ID); err != nil {
		s.Log.Warn("could not record a push", "source", src.ID, "error", err)
	}
	writeJSON(w, http.StatusOK, stats)
	return nil
}

// takeLease waits a while for the source's lease, held by another push.
func (s *server) takeLease(ctx context.Context, sourceID, holder string) (store.Fence, error) {
	deadline := time.Now().Add(pushLeaseWait)
	for {
		fence, _, err := s.Engine.Store.BeginSync(ctx, sourceID, holder, pushLease)
		if !errors.Is(err, store.ErrFenced) {
			return fence, err
		}
		if time.Now().After(deadline) {
			return fence, newError(http.StatusConflict, "busy", "another push to this source is in progress; try again shortly")
		}
		select {
		case <-ctx.Done():
			return fence, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// renewLease keeps a push's lease until ctx ends; losing it cancels the
// push, so its remaining writes are refused rather than interleaved.
func (s *server) renewLease(ctx context.Context, cancel context.CancelCauseFunc, f store.Fence) {
	t := time.NewTicker(pushRenew)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// Any other error may pass; if not, the lease lapses for others to take.
			if err := s.Engine.Store.RenewSync(ctx, f, pushLease); errors.Is(err, store.ErrFenced) {
				cancel(err)
				return
			}
		}
	}
}
