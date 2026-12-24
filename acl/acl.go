// Package acl defines permission tokens. A document's ACL is a list of
// tokens; a person is expanded to the tokens they hold; a document is
// visible when the two share one.
//
//   - public: everyone in the tenant.
//   - user:<email>: one person.
//   - domain:<example.com>: everyone with an email at that domain.
//   - group:<namespace>:<id>: members a source reports, such as a Slack channel.
package acl

import (
	"slices"
	"strings"
)

const Public = "public"

func User(email string) string    { return "user:" + strings.ToLower(strings.TrimSpace(email)) }
func Domain(domain string) string { return "domain:" + strings.ToLower(strings.TrimSpace(domain)) }
func Group(ns, id string) string  { return "group:" + ns + ":" + id }
func IsGroup(token string) bool {
	return strings.HasPrefix(token, "group:") && len(token) > len("group:")
}
func NormalizeEmail(e string) string { return strings.ToLower(strings.TrimSpace(e)) }

// Normalize trims tokens, lowercases emails and domains, and drops empties
// and duplicates, keeping order.
func Normalize(tokens []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		t = strings.TrimSpace(t)
		switch {
		case t == "":
			continue
		case strings.HasPrefix(t, "user:"):
			t = User(t[len("user:"):])
		case strings.HasPrefix(t, "domain:"):
			t = Domain(t[len("domain:"):])
		}
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// Problem says why a normalized token lets nobody in, or "" when it is one
// of the four kinds. A token of another kind is kept, since dropping it
// could leave an ACL empty or make it look right, but no person ever holds
// it.
func Problem(token string) string {
	kind, rest, _ := strings.Cut(token, ":")
	switch kind {
	case Public:
		if token == Public {
			return ""
		}
	case "user":
		if strings.Contains(rest, "@") {
			return ""
		}
		return "user: needs an email address"
	case "domain":
		if rest != "" && !strings.Contains(rest, "@") {
			return ""
		}
		return "domain: needs a domain, such as domain:example.com"
	case "group":
		if ns, id, ok := strings.Cut(rest, ":"); ok && ns != "" && id != "" {
			return ""
		}
		return "group: needs a namespace and an id, such as group:hr-wiki:editors"
	}
	switch low := strings.ToLower(token); {
	case low == Public || low == "everyone" || low == "all" || low == "*" || low == "anyone":
		return `did you mean "public"?`
	case strings.HasPrefix(low, "user:") || strings.HasPrefix(low, "domain:") || strings.HasPrefix(low, "group:"):
		return "the part before the colon is lower case"
	case strings.Contains(token, "@") && !strings.Contains(token, ":"):
		return `an email address needs "user:" before it`
	}
	return "an entry is public, user:<email>, domain:<domain> or group:<namespace>:<id>"
}

// Narrow returns an ACL that only lets in people both lists do, as far as
// the tokens tell: a group's members are not known here, so a token in one
// list and a group in the other share nobody. It is who may read a stored
// document whose next version, with another ACL, is not yet written.
func Narrow(a, b []string) []string {
	if slices.Contains(a, Public) {
		return b
	}
	if slices.Contains(b, Public) {
		return a
	}
	out := []string{}
	for _, t := range a {
		if covers(b, t) {
			out = append(out, t)
		}
	}
	for _, t := range b {
		if covers(a, t) && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}

// covers reports whether tokens hold t, or t is a person at a domain they
// hold.
func covers(tokens []string, t string) bool {
	if slices.Contains(tokens, t) {
		return true
	}
	email, ok := strings.CutPrefix(t, "user:")
	at := strings.LastIndexByte(email, '@')
	return ok && at > 0 && slices.Contains(tokens, Domain(email[at+1:]))
}

// Principal is who a request acts for, expanded to the tokens they hold.
type Principal struct {
	Email  string // empty for nobody
	Tokens []string
	// Sources, when set, limits what this caller may read to those source
	// ids, whatever the documents' ACLs allow (a token's source scope).
	Sources []string
}

// InScope reports whether the principal may read the source's documents.
func (p Principal) InScope(sourceID string) bool {
	if len(p.Sources) == 0 {
		return true
	}
	for _, s := range p.Sources {
		if s == sourceID {
			return true
		}
	}
	return false
}

// Scope narrows the sources a search asked for to those the principal may
// read. With no scope the request stands; with a scope, an empty request
// means the whole scope. ok is false when nothing asked for is in scope.
func (p Principal) Scope(requested []string) (sources []string, ok bool) {
	if len(p.Sources) == 0 {
		return requested, true
	}
	if len(requested) == 0 {
		return p.Sources, true
	}
	for _, s := range requested {
		if p.InScope(s) {
			sources = append(sources, s)
		}
	}
	return sources, len(sources) > 0
}

// Anonymous sees only workspace-wide documents.
func Anonymous() Principal { return Principal{Tokens: []string{Public}} }

// ForEmail holds public, user:<email> and domain:<their domain>; group
// tokens are added by the caller.
func ForEmail(email string) Principal {
	email = NormalizeEmail(email)
	p := Principal{Email: email, Tokens: []string{Public, User(email)}}
	if at := strings.LastIndexByte(email, '@'); at > 0 && at < len(email)-1 {
		p.Tokens = append(p.Tokens, Domain(email[at+1:]))
	}
	return p
}

// CanSee reports whether the principal holds one of the document's tokens.
func (p Principal) CanSee(acl []string) bool {
	for _, a := range acl {
		for _, t := range p.Tokens {
			if a == t {
				return true
			}
		}
	}
	return false
}
