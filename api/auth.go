package api

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/dholliday3/quarry/acl"
	"github.com/dholliday3/quarry/model"
	"github.com/dholliday3/quarry/store"
)

// caller is who a request comes from, after authentication.
type caller struct {
	token     model.Token
	tenant    string
	kind      model.TokenKind
	principal acl.Principal
}

var errUnauthorized = newError(http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")

func bearer(r *http.Request) string {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	scheme, tok, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "bearer") {
		return ""
	}
	return strings.TrimSpace(tok)
}

// authenticate resolves the bearer token and the person the request acts
// for.
func (s *server) authenticate(r *http.Request) (*caller, error) { return s.authenticateAs(r, true) }

// authenticateAs is authenticate; without asPerson, the request acts for
// nobody and X-Quarry-Principal is not read, for routes that answer the
// same whoever asks (a token's source scope still applies).
func (s *server) authenticateAs(r *http.Request, asPerson bool) (*caller, error) {
	secret := bearer(r)
	if secret == "" {
		return nil, errUnauthorized
	}
	tok, err := s.Engine.Store.LookupToken(r.Context(), secret)
	if errors.Is(err, store.ErrNotFound) {
		return nil, errUnauthorized
	}
	if errors.Is(err, store.ErrExpired) {
		return nil, newError(http.StatusUnauthorized, "token_expired", "this token has expired; an admin can make a new one")
	}
	if err != nil {
		return nil, err
	}
	if ok, wait := s.rate.allow(tok.ID); !ok {
		return nil, rateLimited("rate_limited", "requests", wait)
	}
	c := &caller{token: tok, tenant: tok.TenantID, kind: tok.Kind, principal: acl.Anonymous()}
	if tok.Kind == model.Service || tok.Kind == model.User {
		c.principal.Sources = tok.Sources
	}
	if !asPerson {
		return c, nil
	}
	named := strings.TrimSpace(r.Header.Get(PrincipalHeader))
	var email string
	switch tok.Kind {
	case model.User:
		email = acl.NormalizeEmail(tok.Principal)
		if named != "" && acl.NormalizeEmail(named) != email {
			return nil, newError(http.StatusForbidden, "forbidden", "a user token acts only as its own person")
		}
	case model.Admin, model.Service:
		if named != "" {
			if !strings.Contains(named, "@") {
				return nil, badRequest("%s must be an email address", PrincipalHeader)
			}
			email = acl.NormalizeEmail(named)
		}
	case model.Connector:
		// A connector token never searches; it acts as nobody.
	default:
		return nil, errUnauthorized
	}
	if email != "" {
		scope := c.principal.Sources
		if c.principal, err = s.Engine.Principal(r.Context(), tok.TenantID, email); err != nil {
			return nil, err
		}
		c.principal.Sources = scope
	}
	return c, nil
}

// allow refuses a caller whose token kind is not in kinds.
func allow(c *caller, kinds []model.TokenKind) error {
	if slices.Contains(kinds, c.kind) {
		return nil
	}
	return errForbidden
}
