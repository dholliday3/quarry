package model

import (
	"testing"
	"time"
)

func TestParseExpiry(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for in, want := range map[string]string{
		"90d": "2027-03-24T10:00:00Z", "2027-03-31": "2027-03-31T00:00:00Z", " 2027-01-01T02:00:00+02:00 ": "2027-01-01T00:00:00Z",
	} {
		if got, err := ParseExpiry(in, now); err != nil || got.Format(time.RFC3339) != want {
			t.Errorf("%q: %v %v, want %s", in, got, err, want)
		}
	}
	if got, err := ParseExpiry("", now); got != nil || err != nil {
		t.Errorf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"2026-12-24", "0d", "-3d", "soon", "2020-01-01", "99999999d"} {
		if got, err := ParseExpiry(bad, now); err == nil {
			t.Errorf("%q: %v", bad, got)
		}
	}
}
