package acl

import "testing"

func TestProblem(t *testing.T) {
	for _, ok := range []string{"public", "user:a@x.com", "domain:x.com", "group:slack:C1", "group:hr"} {
		if p := Problem(ok); p != "" {
			t.Errorf("%q: %s", ok, p)
		}
	}
	for _, bad := range []string{"Public", "everyone", "a@x.com", "user:bob", "domain:", "domain:a@x.com", "Group:slack:C1", "group:", "role:admin", "slack:C1", "*"} {
		if Problem(bad) == "" {
			t.Errorf("%q passes", bad)
		}
	}
}
