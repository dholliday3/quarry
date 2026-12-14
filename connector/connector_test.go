package connector

import (
	"encoding/json"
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
