package connector

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestDecodeConfig(t *testing.T) {
	var cfg struct {
		Repos []string `json:"repos"`
	}
	if err := DecodeConfig(json.RawMessage(`{"repos": ["api"]}`), &cfg); err != nil || len(cfg.Repos) != 1 {
		t.Fatalf("a plain config: %v %v", cfg, err)
	}
	if err := DecodeConfig(nil, &cfg); err != nil {
		t.Errorf("an empty config: %v", err)
	}
	if err := DecodeConfig(json.RawMessage(`{"repos": ["web"], "group_namespaces": ["files"]}`), &cfg); err != nil || cfg.Repos[0] != "web" {
		t.Errorf("a key the server reads: %v %v", cfg, err)
	}
	for _, bad := range []string{`{"repo": ["api"]}`, `{"repos": ["api"]} {}`, `[]`, `{"repos": 3}`} {
		if err := DecodeConfig(json.RawMessage(bad), &cfg); err == nil {
			t.Errorf("%s should be refused", bad)
		}
	}
}

// A stored config is read leniently: unknown keys are logged by name and
// ignored, so a source stored with a stray key is not stopped for good. A
// new config is still checked strictly.
func TestEnvDecodeConfig(t *testing.T) {
	type auth struct {
		Token string `json:"token"`
	}
	type config struct {
		auth
		Repos  []string `json:"repos"`
		Nested struct {
			On bool `json:"on"`
		} `json:"nested"`
	}
	raw := json.RawMessage(`{"token": "t", "REPOS": ["api"], "group_namespaces": ["x"], "zeta": 1, "alpha": "secret-value"}`)
	var cfg config
	if err := (Env{}).DecodeConfig(raw, &cfg); err == nil {
		t.Fatal("a new config with unknown keys should be refused")
	}
	var logs bytes.Buffer
	env := Env{StoredConfig: true, Log: slog.New(slog.NewTextHandler(&logs, nil))}
	cfg = config{}
	if err := env.DecodeConfig(raw, &cfg); err != nil || cfg.Token != "t" || len(cfg.Repos) != 1 {
		t.Fatalf("stored config: %+v %v", cfg, err)
	}
	if out := logs.String(); !strings.Contains(out, "keys=\"[alpha zeta]\"") || strings.Contains(out, "secret-value") {
		t.Errorf("warning: %s", out)
	}
	logs.Reset()
	cfg = config{}
	if err := env.DecodeConfig(json.RawMessage(`{"nested": {"of": true}}`), &cfg); err != nil || !strings.Contains(logs.String(), "of") {
		t.Errorf("a nested unknown key: %v %s", err, logs.String())
	}
	for _, bad := range []string{`{"repos": 3}`, `{"repos": ["api"]} {}`, `[]`} {
		if err := env.DecodeConfig(json.RawMessage(bad), &cfg); err == nil {
			t.Errorf("stored %s should still be refused", bad)
		}
	}
}
