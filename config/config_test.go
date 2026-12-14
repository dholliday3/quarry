package config

import (
	"path/filepath"
	"testing"
)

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
		{url: "sqlite:///C:/data/quarry.db", path: "C:/data/quarry.db"},
		{url: "file:///c:/quarry.db", path: "c:/quarry.db"},
		{url: "sqlite://localhost/D:/q.db", path: "D:/q.db"},
		{url: "SQLite:///srv/quarry.db", path: "/srv/quarry.db"},
		{url: "FILE:quarry.db", path: "quarry.db"},
	} {
		got, err := SQLitePath(c.url)
		if (err != nil) != c.bad || got != c.path {
			t.Errorf("SQLitePath(%q) = %q, %v; want %q, error %v", c.url, got, err, c.path, c.bad)
		}
	}
}

func TestSQLiteSettings(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("QUARRY_DATABASE_URL", "  sqlite:data/quarry.db\n")
	t.Setenv("QUARRY_DATABASE_POOL_SIZE", "")
	c, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "data", "quarry.db"); c.SQLitePath != want {
		t.Errorf("SQLitePath %q, want the absolute %q", c.SQLitePath, want)
	}
	if c.DatabaseConn != 0 {
		t.Errorf("default read connections %d, want 0 (the SQLite default)", c.DatabaseConn)
	}
	t.Setenv("QUARRY_DATABASE_POOL_SIZE", "12")
	if c, err = FromEnv(); err != nil || c.DatabaseConn != 12 {
		t.Errorf("a set pool size: %d, %v", c.DatabaseConn, err)
	}
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	t.Setenv("QUARRY_DATABASE_POOL_SIZE", "")
	if c, err = FromEnv(); err != nil || c.SQLitePath != "" || c.DatabaseConn != 10 {
		t.Errorf("Postgres: path %q, pool %d, %v", c.SQLitePath, c.DatabaseConn, err)
	}
}
