package store

import "testing"

func TestFingerprints(t *testing.T) {
	const was = "system=7;timeline=1;database=5"
	for _, tc := range []struct {
		was, have string
		moved     bool
		recorded  string
	}{
		{"", was, false, was}, // the first start that records one
		{was, was, false, was},
		{was, "system=8;timeline=1;database=5", true, "system=8;timeline=1;database=5"},
		{was, "system=7;timeline=2;database=5", true, "system=7;timeline=2;database=5"},
		{was, "system=7;timeline=1;database=6", true, "system=7;timeline=1;database=6"},
		// A part this start cannot read says nothing, and keeps its value.
		{was, "system=;timeline=;database=5", false, was},
		{"system=;timeline=;database=5", was, false, was},
		{"system=;timeline=;database=5", "system=;timeline=;database=6", true, "system=;timeline=;database=6"},
	} {
		if got := fingerprintMoved(tc.was, tc.have); got != tc.moved {
			t.Errorf("%q to %q: moved %v", tc.was, tc.have, got)
		}
		if got := mergeFingerprint(tc.was, tc.have, tc.moved); got != tc.recorded {
			t.Errorf("%q to %q: recorded %q, want %q", tc.was, tc.have, got, tc.recorded)
		}
	}
}
