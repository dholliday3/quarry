package files

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dholliday3/quarry/connector"
	"github.com/dholliday3/quarry/connector/conformance"
)

// The model as a folder: each document is a Markdown file in a folder of
// its own with a .quarry-acl beside it. A folder has no teams, so team
// members come from outside, as a directory source would set them.
func TestConformance(t *testing.T) {
	root := t.TempDir()
	base := time.Now().Add(-24 * time.Hour)
	put := func(p, content string, seq uint64) {
		if old, err := os.ReadFile(p); err == nil && string(old) == content {
			return
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		when := base.Add(time.Duration(seq) * 10 * time.Second)
		if err := os.Chtimes(p, when, when); err != nil {
			t.Fatal(err)
		}
	}
	conformance.Run(t, conformance.Case{
		Start: func(t *testing.T, m *conformance.Model) []connector.Connector {
			return []connector.Connector{build(t, root, map[string]any{"path": "."})}
		},
		Publish: func(t *testing.T, m *conformance.Model) {
			for key, d := range m.Docs {
				dir := filepath.Join(root, key)
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				var acl string
				switch d.Audience.Kind {
				case conformance.Everyone:
					acl = "public\n"
				case conformance.Named:
					for _, p := range d.Audience.People {
						acl += "user:" + strings.ToUpper(p) + "\n"
					}
				default:
					acl = fmt.Sprintf("group:files:%s\n", d.Audience.Team)
				}
				put(filepath.Join(dir, ACLFile), acl, m.Seq)
				put(filepath.Join(dir, key+".md"), fmt.Sprintf("# %s\n\n%s\n", d.Title, d.Body), m.Seq)
			}
			entries, err := os.ReadDir(root)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if _, ok := m.Docs[e.Name()]; !ok {
					if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
						t.Fatal(err)
					}
				}
			}
		},
		TeamGroup: func(team string) string { return "group:files:" + team },
	})
}
