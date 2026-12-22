package config

import (
	"path/filepath"
	"strings"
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
	c, err := fromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "data", "quarry.db"); c.SQLitePath != want {
		t.Errorf("SQLitePath %q, want the absolute %q", c.SQLitePath, want)
	}
	if c.Database.PoolSize != 0 {
		t.Errorf("default read connections %d, want 0 (the SQLite default)", c.Database.PoolSize)
	}
	t.Setenv("QUARRY_DATABASE_POOL_SIZE", "12")
	if c, err = fromEnv(); err != nil || c.Database.PoolSize != 12 {
		t.Errorf("a set pool size: %d, %v", c.Database.PoolSize, err)
	}
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	t.Setenv("QUARRY_DATABASE_POOL_SIZE", "")
	if c, err = fromEnv(); err != nil || c.SQLitePath != "" || c.Database.PoolSize != 10 {
		t.Errorf("Postgres: path %q, pool %d, %v", c.SQLitePath, c.Database.PoolSize, err)
	}
}

func TestValidate(t *testing.T) {
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	for _, c := range []struct {
		name string
		env  map[string]string
		bad  string // part of the error; "" for none
	}{
		{name: "defaults"},
		{name: "no hash dims", env: map[string]string{"QUARRY_HASH_DIMS": "0"}, bad: "QUARRY_HASH_DIMS"},
		{name: "sync interval 0", env: map[string]string{"QUARRY_SYNC_INTERVAL_SECS": "0"}, bad: "QUARRY_SYNC_INTERVAL_SECS"},
		{name: "sync interval 1", env: map[string]string{"QUARRY_SYNC_INTERVAL_SECS": "1"}},
		{name: "embeddings key alone", env: map[string]string{"QUARRY_EMBEDDINGS_KEY": "sk"}, bad: "QUARRY_EMBEDDINGS_URL"},
		{name: "embeddings url not http", env: map[string]string{"QUARRY_EMBEDDINGS_URL": "api.openai.com/v1", "QUARRY_EMBEDDINGS_MODEL": "m"}, bad: "QUARRY_EMBEDDINGS_URL (embeddings.url) must be an http(s) URL"},
		{name: "embeddings", env: map[string]string{"QUARRY_EMBEDDINGS_URL": "http://tei:8080/v1", "QUARRY_EMBEDDINGS_MODEL": "m", "QUARRY_EMBEDDINGS_KEY": "k"}},
		{name: "rerank url not http", env: map[string]string{"QUARRY_RERANK_PROVIDER": "cohere", "QUARRY_RERANK_URL": "ftp://x"}, bad: "QUARRY_RERANK_URL (rerank.url) must be an http(s) URL"},
		{name: "unknown rerank provider", env: map[string]string{"QUARRY_RERANK_PROVIDER": "acme"}, bad: "QUARRY_RERANK_PROVIDER"},
		{name: "custom rerank provider", env: map[string]string{"QUARRY_RERANK_PROVIDER": "acme", "QUARRY_RERANK_URL": "https://rerank.acme/v1"}},
		{name: "rerank key alone", env: map[string]string{"QUARRY_RERANK_KEY": "k"}, bad: "QUARRY_RERANK_PROVIDER"},
		{name: "pool too large", env: map[string]string{"QUARRY_DATABASE_POOL_SIZE": "3000000000"}, bad: "QUARRY_DATABASE_POOL_SIZE"},
		{name: "pool 0", env: map[string]string{"QUARRY_DATABASE_POOL_SIZE": "0"}},
		{name: "intercom access", env: map[string]string{"QUARRY_INTERCOM_CONVERSATION_ACCESS": "everyone"}, bad: "QUARRY_INTERCOM_CONVERSATION_ACCESS"},
		{name: "intercom workspace", env: map[string]string{"QUARRY_INTERCOM_CONVERSATION_ACCESS": "workspace"}},
		// Times past these caps would overflow into negative durations.
		{name: "huge shutdown grace", env: map[string]string{"QUARRY_SHUTDOWN_GRACE_SECS": "9223372036854775807"}, bad: "QUARRY_SHUTDOWN_GRACE_SECS (server.shutdown_grace_secs) must be at most 86400 (a day)"},
		{name: "huge http timeout", env: map[string]string{"QUARRY_CONNECTORS_HTTP_TIMEOUT_SECS": "86401"}, bad: "at most 86400"},
		{name: "day http timeout", env: map[string]string{"QUARRY_CONNECTORS_HTTP_TIMEOUT_SECS": "86400"}},
		{name: "huge pdf timeout", env: map[string]string{"QUARRY_PARSE_PDF_TIMEOUT_SECS": "9999999999999"}, bad: "QUARRY_PARSE_PDF_TIMEOUT_SECS"},
		{name: "huge assist timeout", env: map[string]string{"QUARRY_ASSIST_PICK_TIMEOUT_SECS": "9999999999999"}, bad: "QUARRY_ASSIST_PICK_TIMEOUT_SECS"},
		{name: "huge rerank timeout", env: map[string]string{"QUARRY_RERANK_TIMEOUT_SECS": "9999999999999"}, bad: "QUARRY_RERANK_TIMEOUT_SECS"},
		{name: "huge cache ttl", env: map[string]string{"QUARRY_QUERY_CACHE_TTL_SECS": "9999999999999"}, bad: "at most 315360000 (10 years)"},
		{name: "huge reader ttl", env: map[string]string{"QUARRY_FETCH_READER_TTL_SECS": "9999999999999"}, bad: "QUARRY_FETCH_READER_TTL_SECS"},
		{name: "huge interval", env: map[string]string{"QUARRY_SYNC_INTERVAL_SECS": "9999999999999"}, bad: "QUARRY_SYNC_INTERVAL_SECS"},
		{name: "huge log days", env: map[string]string{"QUARRY_SEARCH_LOG_DAYS": "106751992"}, bad: "QUARRY_SEARCH_LOG_DAYS (search.log_days) must be at most 3650"},
		{name: "ten years of log", env: map[string]string{"QUARRY_SEARCH_LOG_DAYS": "3650"}},
		{name: "no change log", env: map[string]string{"QUARRY_CHANGES_KEEP_DAYS": "0"}, bad: "QUARRY_CHANGES_KEEP_DAYS (changes.keep_days) must be 1 or more"},
		{name: "huge change log", env: map[string]string{"QUARRY_CHANGES_KEEP_DAYS": "3651"}, bad: "QUARRY_CHANGES_KEEP_DAYS (changes.keep_days) must be at most 3650"},
		{name: "a day of changes", env: map[string]string{"QUARRY_CHANGES_KEEP_DAYS": "1"}},
		{name: "huge github reconcile", env: map[string]string{"QUARRY_GITHUB_RECONCILE_HOURS": "9999999999999"}, bad: "QUARRY_GITHUB_RECONCILE_HOURS"},
		{name: "huge intercom reconcile", env: map[string]string{"QUARRY_INTERCOM_RECONCILE_HOURS": "8761"}, bad: "QUARRY_INTERCOM_RECONCILE_HOURS"},
		{name: "huge slack prune", env: map[string]string{"QUARRY_SLACK_PRUNE_HOURS": "8761"}, bad: "QUARRY_SLACK_PRUNE_HOURS (connectors.slack.prune_hours) must be at most 8760"},
		{name: "huge drive prune", env: map[string]string{"QUARRY_GOOGLE_DRIVE_PRUNE_HOURS": "9999999999999"}, bad: "QUARRY_GOOGLE_DRIVE_PRUNE_HOURS"},
		{name: "huge github prune", env: map[string]string{"QUARRY_GITHUB_PRUNE_HOURS": "8761"}, bad: "QUARRY_GITHUB_PRUNE_HOURS"},
		{name: "huge intercom prune", env: map[string]string{"QUARRY_INTERCOM_PRUNE_HOURS": "8761"}, bad: "QUARRY_INTERCOM_PRUNE_HOURS"},
		{name: "negative prune", env: map[string]string{"QUARRY_SLACK_PRUNE_HOURS": "-1"}, bad: "QUARRY_SLACK_PRUNE_HOURS"},
		{name: "a year of prune", env: map[string]string{"QUARRY_SLACK_PRUNE_HOURS": "8760", "QUARRY_GOOGLE_DRIVE_PRUNE_HOURS": "0"}},
		// 0 workers meant the default (2) before the settings file, and still does.
		{name: "workers 0", env: map[string]string{"QUARRY_SYNC_WORKERS": "0"}},
		{name: "assist url", env: map[string]string{"QUARRY_ASSIST_URL": "localhost:8080", "QUARRY_ASSIST_MODEL": "m"}, bad: "QUARRY_ASSIST_URL (assist.url) must be an http(s) URL"},
	} {
		t.Run(c.name, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			_, err := fromEnv()
			if c.bad == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad)) {
				t.Fatalf("error %v, want one about %s", err, c.bad)
			}
		})
	}
}

// reconcile_hours, prune_hours's older name, still sets how often GitHub
// and Intercom sources prune; prune_hours wins when both are set, with a
// note.
func TestPruneHoursAlias(t *testing.T) {
	t.Setenv("QUARRY_DATABASE_URL", "postgres://quarry@db/quarry")
	for _, k := range []string{"QUARRY_GITHUB_PRUNE_HOURS", "QUARRY_GITHUB_RECONCILE_HOURS", "QUARRY_INTERCOM_PRUNE_HOURS",
		"QUARRY_INTERCOM_RECONCILE_HOURS", "QUARRY_SLACK_PRUNE_HOURS", "QUARRY_GOOGLE_DRIVE_PRUNE_HOURS"} {
		t.Setenv(k, "")
	}
	c, err := fromEnv()
	if err != nil {
		t.Fatal(err)
	}
	cn := c.Connectors
	if cn.GitHub.PruneHours != 6 || cn.Intercom.PruneHours != 24 || cn.Slack.PruneHours != 168 || cn.GoogleDrive.PruneHours != 24 {
		t.Errorf("defaults: %+v", cn)
	}
	if len(c.Notes) != 0 {
		t.Errorf("notes: %v", c.Notes)
	}

	// The older name alone applies, 0 included.
	t.Setenv("QUARRY_GITHUB_RECONCILE_HOURS", "0")
	t.Setenv("QUARRY_INTERCOM_RECONCILE_HOURS", "12")
	if c, err = fromEnv(); err != nil {
		t.Fatal(err)
	}
	if c.Connectors.GitHub.PruneHours != 0 || c.Connectors.Intercom.PruneHours != 12 || len(c.Notes) != 0 {
		t.Errorf("reconcile_hours alone: %+v, notes %v", c.Connectors, c.Notes)
	}
	if got := c.Sources["connectors.github.prune_hours"]; got != "via connectors.github.reconcile_hours" {
		t.Errorf("source of prune_hours: %q", got)
	}

	// Both: prune_hours wins, from a file or the environment, with a note.
	path := writeFile(t, "connectors:\n  github:\n    prune_hours: 3\n", 0o600)
	if c, err = Load(path); err != nil {
		t.Fatal(err)
	}
	if c.Connectors.GitHub.PruneHours != 3 || c.Connectors.Intercom.PruneHours != 12 {
		t.Errorf("both set: %+v", c.Connectors)
	}
	if len(c.Notes) != 1 || !strings.Contains(c.Notes[0], "QUARRY_GITHUB_RECONCILE_HOURS (connectors.github.reconcile_hours)") ||
		!strings.Contains(c.Notes[0], "wins") {
		t.Errorf("notes: %v", c.Notes)
	}
	t.Setenv("QUARRY_INTERCOM_PRUNE_HOURS", "48")
	if c, err = fromEnv(); err != nil || c.Connectors.Intercom.PruneHours != 48 || len(c.Notes) != 1 {
		t.Errorf("intercom both set: %d, %v, %v", c.Connectors.Intercom.PruneHours, c.Notes, err)
	}
}
