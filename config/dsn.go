package config

import (
	"errors"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// hiddenDSN is how a database URL is shown when it cannot be read well
// enough to hide just its password.
const hiddenDSN = "(set, hidden)"

// passwordKey says whether a connection parameter holds a password.
// Postgres takes one as password (also in a URL's query) and, for an
// encrypted client key, as sslpassword.
func passwordKey(k string) bool {
	k = strings.ToLower(strings.TrimSpace(k))
	return k == "password" || k == "sslpassword"
}

// redactDatabaseURL returns a database URL fit to print, and whether the
// string itself carries a password. A password may come as a URL's
// user:password, as ?password= in its query, or as password=... in the
// key/value form (host=h user=u password=S); each is replaced with
// "hidden". A string that cannot be read is shown as "(set, hidden)" and
// counted as a secret: printing it raw could print a password.
func redactDatabaseURL(raw string) (string, bool) {
	if strings.TrimSpace(raw) == "" {
		return raw, false
	}
	if p, err := SQLitePath(raw); p != "" && err == nil {
		return raw, false
	}
	shown, secret, err := redactDSN(raw)
	if err != nil {
		return hiddenDSN, true
	}
	// Postgres must read it the same way, or what was hidden may not be
	// what it takes as the password.
	cfg, err := pgconn.ParseConfig(raw)
	if err != nil {
		return hiddenDSN, true
	}
	if secret && cfg.Password != "" && strings.Contains(shown, cfg.Password) {
		return hiddenDSN, true
	}
	return shown, secret
}

var errDSN = errors.New("unreadable connection string")

func redactDSN(raw string) (string, bool, error) {
	if strings.HasPrefix(raw, "postgres://") || strings.HasPrefix(raw, "postgresql://") {
		return redactPostgresURL(raw)
	}
	if strings.Contains(raw, "://") {
		return "", false, errDSN
	}
	return redactKeyValue(raw)
}

func redactPostgresURL(raw string) (string, bool, error) {
	u, err := url.Parse(raw)
	// A fragment or an opaque part means a character such as # in the
	// password was read as something else: part of the password would
	// show.
	if err != nil || u.Opaque != "" || u.Fragment != "" || strings.Contains(raw, "#") {
		return "", false, errDSN
	}
	secret := false
	if u.User != nil {
		if p, ok := u.User.Password(); ok {
			if p != "" {
				secret = true
			}
			u.User = url.UserPassword(u.User.Username(), "hidden")
		}
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return "", false, errDSN
	}
	for k, vs := range q {
		if !passwordKey(k) {
			continue
		}
		for i, v := range vs {
			if v != "" {
				secret = true
			}
			vs[i] = "hidden"
		}
	}
	u.RawQuery = q.Encode()
	return u.String(), secret, nil
}

// redactKeyValue reads the key/value form libpq takes: key = value pairs
// split by spaces, a value either bare or in single quotes, with
// backslash escapes in both.
func redactKeyValue(s string) (string, bool, error) {
	var out []string
	secret := false
	i := 0
	skip := func() {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
	}
	for {
		skip()
		if i >= len(s) {
			break
		}
		start := i
		for i < len(s) && s[i] != '=' && !isSpace(s[i]) {
			i++
		}
		key := s[start:i]
		skip()
		if key == "" || i >= len(s) || s[i] != '=' {
			return "", false, errDSN
		}
		i++
		skip()
		var val strings.Builder
		if i < len(s) && s[i] == '\'' {
			i++
			closed := false
			for i < len(s) {
				c := s[i]
				if c == '\\' && i+1 < len(s) {
					val.WriteByte(s[i+1])
					i += 2
					continue
				}
				i++
				if c == '\'' {
					closed = true
					break
				}
				val.WriteByte(c)
			}
			if !closed {
				return "", false, errDSN
			}
		} else {
			for i < len(s) && !isSpace(s[i]) {
				if s[i] == '\\' && i+1 < len(s) {
					i++
				}
				val.WriteByte(s[i])
				i++
			}
		}
		v := val.String()
		if passwordKey(key) {
			if v != "" {
				secret = true
			}
			out = append(out, key+"=hidden")
			continue
		}
		out = append(out, key+"="+quoteValue(v))
	}
	return strings.Join(out, " "), secret, nil
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func quoteValue(v string) string {
	if v != "" && !strings.ContainsAny(v, " \t\n\r\f\v'\\") {
		return v
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}
