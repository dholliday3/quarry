package all

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/dholliday3/quarry/connector"
)

func TestRegister(t *testing.T) {
	r := connector.NewRegistry()
	Register(r)
	if got := strings.Join(r.Kinds(), ","); got != "files,github,google_drive,google_groups,intercom,push,slack" {
		t.Fatalf("kinds %s", got)
	}
	root := t.TempDir()
	if _, err := r.Build("files", json.RawMessage(`{"path":".","acl":["public"]}`), connector.Env{FilesRoot: root}); err != nil {
		t.Errorf("files: %v", err)
	}
	if _, err := r.Build("files", json.RawMessage(`{"path":"."}`), connector.Env{}); err == nil {
		t.Error("files with no root must fail")
	}
	if _, err := r.Build("slack", json.RawMessage(`{"token":"xoxb-x"}`), connector.Env{}); err != nil {
		t.Errorf("slack: %v", err)
	}
	if _, err := r.Build("google_drive", nil, connector.Env{}); err == nil {
		t.Error("google_drive with no config must fail")
	}
}
