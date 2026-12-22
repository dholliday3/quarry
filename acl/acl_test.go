package acl

import (
	"slices"
	"testing"
)

func TestNarrow(t *testing.T) {
	for _, tc := range []struct{ a, b, want []string }{
		{[]string{Public}, []string{"user:ana@x.com"}, []string{"user:ana@x.com"}},
		{[]string{"group:docs:hr"}, []string{Public, "user:ana@x.com"}, []string{"group:docs:hr"}},
		{[]string{"user:ana@x.com", "user:bob@x.com"}, []string{"user:bob@x.com", "user:cy@x.com"}, []string{"user:bob@x.com"}},
		{[]string{"domain:x.com"}, []string{"user:ana@x.com", "user:eve@evil-x.com"}, []string{"user:ana@x.com"}},
		{[]string{"user:ana@x.com"}, []string{"domain:x.com"}, []string{"user:ana@x.com"}},
		{[]string{"group:docs:hr"}, []string{"user:ana@x.com"}, []string{}},
		{[]string{Public}, []string{}, []string{}},
	} {
		if got := Narrow(tc.a, tc.b); !slices.Equal(got, tc.want) {
			t.Errorf("Narrow(%q, %q) = %q, want %q", tc.a, tc.b, got, tc.want)
		}
	}
}
