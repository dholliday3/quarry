package config

import "testing"

func TestSQLitePath(t *testing.T) {
	for _, c := range []struct {
		url, path string
		bad       bool
	}{
		{url: "postgres://quarry@db:5432/quarry?sslmode=disable"},
		{url: "postgresql://quarry@db/quarry"},
		{url: "sqlite:///srv/quarry/quarry.db", path: "/srv/quarry/quarry.db"},
		{url: "sqlite://localhost/srv/quarry.db", path: "/srv/quarry.db"},
		{url: "sqlite:quarry.db", path: "quarry.db"},
		{url: "sqlite:data/my%20quarry.db", path: "data/my quarry.db"},
		{url: "file:///srv/quarry.db", path: "/srv/quarry.db"},
		{url: "file:quarry.db", path: "quarry.db"},
		{url: "sqlite://db.example.com/quarry.db", bad: true},
		{url: "sqlite:quarry.db?mode=memory", bad: true},
		{url: "sqlite::memory:", bad: true},
		{url: "sqlite:", bad: true},
		{url: "sqlite:///", bad: true},
	} {
		got, err := SQLitePath(c.url)
		if (err != nil) != c.bad || got != c.path {
			t.Errorf("SQLitePath(%q) = %q, %v; want %q, error %v", c.url, got, err, c.path, c.bad)
		}
	}
}
