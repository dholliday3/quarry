// Package google indexes Google Workspace: Drive files (kind google_drive)
// and Groups memberships (kind google_groups).
//
// Auth is a service account with domain-wide delegation: Quarry
// impersonates each user it crawls, and the admin for the Directory API.
// For Drive alone, an OAuth access token a platform already holds for one
// user (access_token) works too.
//
// Config keys shared by both kinds:
//
//   - service_account: the JSON key, as an object or a string (resolved from
//     a secret reference by the caller).
//   - token_uri: optional; the OAuth token endpoint, default the key's own,
//     https://oauth2.googleapis.com/token.
//   - api_base: optional; the API host, default https://www.googleapis.com.
//     Both are honoured only when custom endpoints are allowed.
//
// See drive.go and groups.go for each kind's own keys.
//
// Scopes to grant the service account: drive.readonly, and for all_users or
// Groups, admin.directory.user.readonly and admin.directory.group.readonly.
package google

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"golang.org/x/oauth2/jwt"
	"google.golang.org/api/option"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/internal/connutil"
)

// OAuth scopes.
const (
	DriveScope  = "https://www.googleapis.com/auth/drive.readonly"
	UsersScope  = "https://www.googleapis.com/auth/admin.directory.user.readonly"
	GroupsScope = "https://www.googleapis.com/auth/admin.directory.group.readonly"
)

// Vendor endpoints.
const (
	DefaultTokenURI = "https://oauth2.googleapis.com/token"
	DefaultAPIBase  = "https://www.googleapis.com"
)

// authConfig holds the keys both kinds share; each kind's config embeds
// it, so one decode sees every key and refuses the ones neither knows.
type authConfig struct {
	ServiceAccount json.RawMessage `json:"service_account"`
	AccessToken    string          `json:"access_token"`
	TokenURI       string          `json:"token_uri"`
	APIBase        string          `json:"api_base"`
}

// auth mints HTTP clients that act as one user each.
type auth struct {
	jwt   *jwt.Config // nil with an access token
	token string
	// apiBase is empty for Google's own endpoints.
	apiBase string
	env     connector.Env
	log     *slog.Logger
	// tokenCtx carries the HTTP client the token endpoint is called with.
	tokenCtx context.Context
	// sleep is replaceable in tests.
	sleep func(context.Context, time.Duration) error

	mu      sync.Mutex
	clients map[string]*http.Client // subject + scopes -> client
}

func newAuth(cfg authConfig, env connector.Env, scopes ...string) (*auth, error) {
	a := &auth{env: env, log: env.Log, clients: map[string]*http.Client{}, sleep: connutil.Sleep}
	if a.log == nil {
		a.log = slog.New(slog.DiscardHandler)
	}
	if a.env.HTTP == nil {
		a.env.HTTP = &http.Client{Timeout: 60 * time.Second}
	}
	a.tokenCtx = context.WithValue(context.Background(), oauth2.HTTPClient, a.env.HTTP)

	base, err := env.Endpoint(strings.TrimRight(cfg.APIBase, "/"), DefaultAPIBase)
	if err != nil {
		return nil, err
	}
	if base != DefaultAPIBase {
		a.apiBase = base
	}

	sa := cfg.ServiceAccount
	var s string
	if json.Unmarshal(sa, &s) == nil {
		sa = json.RawMessage(s)
	}
	switch {
	case len(sa) > 0 && string(sa) != "null" && string(sa) != `""`:
		conf, err := google.JWTConfigFromJSON(sa, scopes...)
		if err != nil {
			return nil, fmt.Errorf("service_account is not a service account JSON key: %w", err)
		}
		if conf.Email == "" || len(conf.PrivateKey) == 0 {
			return nil, errors.New("service_account lacks client_email or private_key")
		}
		uri := cfg.TokenURI
		if uri == "" {
			uri = conf.TokenURL
		}
		if conf.TokenURL, err = env.Endpoint(uri, DefaultTokenURI); err != nil {
			return nil, fmt.Errorf("token_uri: %w", err)
		}
		a.jwt = conf
	case cfg.AccessToken != "":
		a.token = cfg.AccessToken
	default:
		return nil, errors.New("google sources need service_account or access_token")
	}
	return a, nil
}

// impersonates reports whether this auth acts as users of the domain.
func (a *auth) impersonates() bool { return a.jwt != nil }

// client returns an HTTP client acting as subject with these scopes;
// tokens are cached and refreshed, and rate limits waited out (retrying).
func (a *auth) client(subject string, scopes ...string) *http.Client {
	key := subject + "\x00" + strings.Join(scopes, " ")
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.clients[key]; ok {
		return c
	}
	var src oauth2.TokenSource
	if a.jwt == nil {
		src = oauth2.StaticTokenSource(&oauth2.Token{AccessToken: a.token, TokenType: "Bearer"})
	} else {
		conf := *a.jwt
		conf.Subject = subject
		conf.Scopes = scopes
		src = conf.TokenSource(a.tokenCtx)
	}
	base := a.env.HTTP.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	c := &http.Client{Transport: &retrying{
		client: &http.Client{
			Transport: &oauth2.Transport{Source: oauth2.ReuseTokenSource(nil, src), Base: base},
			Timeout:   a.env.HTTP.Timeout,
			// The outer client follows redirects.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log: a.log, sleep: func(ctx context.Context, d time.Duration) error { return a.sleep(ctx, d) },
	}}
	a.clients[key] = c
	return c
}

// options are the client options for one API: its endpoint when a custom
// base is set (path is the API's path under the host, such as
// "/drive/v3/"), and the HTTP client.
func (a *auth) options(path string, c *http.Client) []option.ClientOption {
	opts := []option.ClientOption{option.WithHTTPClient(c)}
	if a.apiBase != "" {
		opts = append(opts, option.WithEndpoint(a.apiBase+path))
	}
	return opts
}
