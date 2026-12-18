package store

import (
	"errors"
	"testing"
)

func TestChangeCursors(t *testing.T) {
	c := ChangeCursor{Log: "0af3", TX: 12, Seq: 7, Mark: EntryMark("doc_1")}
	if s := c.String(); s != "c3.0af3.12.7."+c.Mark || len(c.Mark) != 16 {
		t.Errorf("String = %q", s)
	}
	for _, c := range []ChangeCursor{c, {Log: "0af3", TX: 12}} {
		if back, err := ParseChangeCursor(c.String()); err != nil || back != c {
			t.Errorf("%+v read back as %+v, %v", c, back, err)
		}
	}
	if z, err := ParseChangeCursor(""); err != nil || z != (ChangeCursor{}) {
		t.Errorf("empty: %+v, %v", z, err)
	}
	// Cursors from before the log was released, which named no log or
	// marked no entry: expired, not read as places in this one.
	for _, s := range []string{"c1.0.5", "c1.881.12", "c2.0af3.12.7"} {
		if _, err := ParseChangeCursor(s); !errors.Is(err, ErrCursorExpired) {
			t.Errorf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"nope", "c1.1", "c1.-1.2", "c1.01.2", "c2.0af3.1", "c2..1.2", "c2.0AF3.1.2", "c2.xyz.1.2",
		"c2.0af3.-1.2", "c2.0af3.1.02", "c3.0af3.1.2", "c2.0af3.1.2.3", "c3.0af3.1.2.abc",
		"c3.0af3.1.2.0123456789ABCDEF", "c3.0af3.1.2.0123456789abcdef0", "c4.0af3.1.2."} {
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

// A cursor at an entry is good while the log holds that entry there, or
// none (pruned); another entry there, or a place past every seq the log
// gave out, is a log replaced by an older copy.
func TestCheckPlace(t *testing.T) {
	at := ChangeCursor{Log: "0af3", TX: 12, Seq: 7, Mark: EntryMark("doc_1")}
	for _, tc := range []struct {
		name    string
		after   ChangeCursor
		lastSeq int64
		held    *LoggedEntry
		ok      bool
	}{
		{"the start", ChangeCursor{}, 0, nil, true},
		{"the entry", at, 7, &LoggedEntry{TX: 12, DocumentID: "doc_1"}, true},
		{"the entry, more since", at, 90, &LoggedEntry{TX: 12, DocumentID: "doc_1"}, true},
		{"pruned", at, 90, nil, true},
		{"past every seq", at, 6, nil, false},
		{"another document there", at, 90, &LoggedEntry{TX: 12, DocumentID: "doc_2"}, false},
		{"another transaction there", at, 90, &LoggedEntry{TX: 13, DocumentID: "doc_1"}, false},
		{"no mark", ChangeCursor{Log: "0af3", TX: 12}, 0, nil, true},
		{"no mark, past every seq", ChangeCursor{Log: "0af3", Seq: 3}, 2, &LoggedEntry{DocumentID: "doc_1"}, false},
	} {
		if err := CheckPlace(tc.after, tc.lastSeq, tc.held); (err == nil) != tc.ok || (err != nil && !errors.Is(err, ErrCursorExpired)) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}
