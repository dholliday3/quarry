package store

import (
	"errors"
	"testing"
)

func TestChangeCursors(t *testing.T) {
	c := ChangeCursor{Log: "0af3", TX: 12, Seq: 7}
	if s := c.String(); s != "c2.0af3.12.7" {
		t.Errorf("String = %q", s)
	}
	if back, err := ParseChangeCursor(c.String()); err != nil || back != c {
		t.Errorf("read back as %+v, %v", back, err)
	}
	if z, err := ParseChangeCursor(""); err != nil || z != (ChangeCursor{}) {
		t.Errorf("empty: %+v, %v", z, err)
	}
	// Cursors from before the log was released name no log: expired, not
	// read as places in this one.
	for _, s := range []string{"c1.0.5", "c1.881.12"} {
		if _, err := ParseChangeCursor(s); !errors.Is(err, ErrCursorExpired) {
			t.Errorf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"nope", "c1.1", "c1.-1.2", "c1.01.2", "c2.0af3.1", "c2..1.2", "c2.0AF3.1.2", "c2.xyz.1.2",
		"c2.0af3.-1.2", "c2.0af3.1.02", "c3.0af3.1.2", "c2.0af3.1.2.3"} {
		if _, err := ParseChangeCursor(s); !errors.Is(err, ErrBadCursor) {
			t.Errorf("%s: %v", s, err)
		}
	}
	pruned := ChangeCursor{TX: 12, Seq: 7}
	for _, tc := range []struct {
		after ChangeCursor
		log   string
		ok    bool
	}{
		{ChangeCursor{}, "0af3", true},                            // the start
		{ChangeCursor{Log: "0af3", TX: 12, Seq: 7}, "0af3", true}, // at the entry pruned
		{ChangeCursor{Log: "0af3", TX: 13}, "0af3", true},
		{ChangeCursor{Log: "0af3", TX: 12, Seq: 6}, "0af3", false}, // before it
		{ChangeCursor{Log: "0af3", TX: 11, Seq: 99}, "0af3", false},
		{ChangeCursor{Log: "beef", TX: 13}, "0af3", false}, // another log
	} {
		if err := CheckCursor(tc.after, tc.log, pruned); (err == nil) != tc.ok || (err != nil && !errors.Is(err, ErrCursorExpired)) {
			t.Errorf("%+v in %s: %v", tc.after, tc.log, err)
		}
	}
}
