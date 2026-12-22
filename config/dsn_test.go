package config

import (
	"strings"
	"testing"
)

// quarry settings never prints a database password, in whichever form
// Postgres takes it, and a string it cannot read is hidden whole.
func TestDatabaseURLIsShownWithoutItsPassword(t *testing.T) {
	clearEnv(t)
	for _, c := range []struct {
		url, want string
		secret    bool
	}{
		{"postgres://quarry:hunter2@db/quarry", "postgres://quarry:hidden@db/quarry", true},
		{"postgres://quarry@db/quarry?sslmode=disable&password=hunter2", "postgres://quarry@db/quarry?password=hidden&sslmode=disable", true},
		{"postgresql://quarry@db/quarry?PASSWORD=hunter2", "postgresql://quarry@db/quarry?PASSWORD=hidden", true},
		{"postgres://quarry@db/quarry?sslpassword=hunter2", "postgres://quarry@db/quarry?sslpassword=hidden", true},
		{"host=db user=quarry password=hunter2 dbname=quarry", "host=db user=quarry password=hidden dbname=quarry", true},
		{"host=db password = 'hun ter2' user=quarry", "host=db password=hidden user=quarry", true},
		{`host=db password='hun\'ter2'`, "host=db password=hidden", true},
		{"host=db user=quarry", "host=db user=quarry", false},
		{"postgres://quarry@db/quarry", "postgres://quarry@db/quarry", false},
		{"postgres://quarry:@db/quarry", "postgres://quarry:hidden@db/quarry", false},
		{"sqlite:quarry.db", "sqlite:quarry.db", false},
		{"", "", false},
		// Unreadable: hidden whole.
		{"postgres://quarry:hun#ter2@db/quarry", hiddenDSN, true},
		{"postgres://quarry:hunter2@db/%zz", hiddenDSN, true},
		{"host=db password='hunter2", hiddenDSN, true},
		{"mysql://quarry:hunter2@db/quarry", hiddenDSN, true},
		{"hunter2", hiddenDSN, true},
	} {
		got, secret := redactDatabaseURL(c.url)
		if got != c.want || secret != c.secret {
			t.Errorf("%q: shown %q secret %v; want %q %v", c.url, got, secret, c.want, c.secret)
		}
		if strings.Contains(got, "hunter2") || strings.Contains(got, "ter2") {
			t.Errorf("%q: shown %q holds the password", c.url, got)
		}
		cfg := Defaults()
		cfg.Database.URL = c.url
		for _, s := range Settings() {
			if s.Key == "database.url" {
				if shown := cfg.Display(s); shown != c.want {
					t.Errorf("%q: quarry settings shows %q", c.url, shown)
				}
			}
		}
	}
}

// A settings file holding a database password in any form gets the
// permission warning; an empty secret does not.
func TestReadableFileWarningCoversEveryPasswordForm(t *testing.T) {
	clearEnv(t)
	for _, c := range []struct {
		body string
		warn bool
	}{
		{"database:\n  url: postgres://quarry@db/quarry?password=pw\n", true},
		{"database:\n  url: host=db user=quarry password=pw\n", true},
		{"database:\n  url: host=db user=quarry\n", false},
		{"database:\n  url: postgres://quarry@db/quarry\nauth:\n  admin_token: \"\"\n", false},
	} {
		cfg, err := Load(writeFile(t, c.body, 0o644))
		if err != nil {
			t.Fatalf("%q: %v", c.body, err)
		}
		if got := len(cfg.Notes) == 1 && strings.Contains(cfg.Notes[0], "can be read by other users"); got != c.warn {
			t.Errorf("%q: notes %q, want a warning: %v", c.body, cfg.Notes, c.warn)
		}
	}
}
