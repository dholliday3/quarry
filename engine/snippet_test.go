package engine

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func filler(n int, word string) string {
	return strings.TrimSpace(strings.Repeat(word+" ", n))
}

func TestSnippetShowsTheMatchingText(t *testing.T) {
	// A long passage whose only match is far past where a plain cut-off
	// would stop.
	long := filler(400, "lorem") + " the cobalt heron ledger was signed " + filler(400, "ipsum")
	got := snippet([]Passage{{Text: long}}, []string{"who signed the cobalt heron ledger?"})
	if !strings.Contains(got, "cobalt heron ledger") {
		t.Fatalf("match missing: %q", got)
	}
	if len(got) > snippetMax || !strings.HasPrefix(got, "…") || !strings.HasSuffix(got, "…") {
		t.Fatalf("snippet %d chars: %q", len(got), got)
	}

	// Two passages that each match a different word: both are shown.
	a := filler(300, "alpha") + " invoice " + filler(300, "alpha")
	b := filler(300, "beta") + " refund " + filler(300, "beta")
	got = snippet([]Passage{{Text: a}, {Text: b}}, []string{"invoice", "refund"})
	if !strings.Contains(got, "invoice") || !strings.Contains(got, "refund") || strings.Index(got, "invoice") > strings.Index(got, "refund") {
		t.Fatalf("two matches: %q", got)
	}

	// No match: the start of the first passage.
	got = snippet([]Passage{{Text: "Opening words. " + filler(500, "x")}}, []string{"zebra"})
	if !strings.HasPrefix(got, "Opening words.") || len(got) > snippetMax {
		t.Fatalf("no match: %q", got)
	}

	// Short documents are shown whole.
	if got := snippet([]Passage{{Text: "Short  text."}, {Text: "More."}}, []string{"text"}); got != "Short text. … More." {
		t.Fatalf("short: %q", got)
	}
	if snippet(nil, []string{"a"}) != "" || snippet([]Passage{{Text: "  "}}, nil) != "" {
		t.Fatal("no text")
	}

	// Long tokens before the match: still within the budget, match kept.
	got = snippet([]Passage{{Text: strings.Repeat("a", 3000) + " " + filler(50, "short") + " the cobalt heron " + filler(200, "tail")}},
		[]string{"cobalt heron"})
	if !strings.Contains(got, "cobalt heron") || len(got) > snippetMax {
		t.Fatalf("long token: %d %q", len(got), got)
	}
	// Short tokens then long words: still within the budget.
	got = snippet([]Passage{{Text: filler(600, "a") + " " + filler(300, "extraordinarily") + " target " + filler(300, "extraordinarily")}},
		[]string{"target"})
	if !strings.Contains(got, "target") || len(got) > snippetMax {
		t.Fatalf("mixed words: %d %q", len(got), got)
	}
	// Text with no spaces (Chinese) is cut on character boundaries.
	got = snippet([]Passage{{Text: strings.Repeat("报销政策说明", 400)}}, []string{"报销"})
	if !utf8.ValidString(got) || len(got) > snippetMax {
		t.Fatalf("cjk: %d", len(got))
	}
	// Common-word pairs alone don't count as a match.
	got = snippet([]Passage{{Text: "Opening words. " + filler(200, "x") + " is the " + filler(200, "y")}}, []string{"what is the zebra"})
	if !strings.HasPrefix(got, "Opening words.") {
		t.Fatalf("stop pair: %q", got)
	}
	// A match in the second passage only: marked as cut at both ends.
	got = snippet([]Passage{{Text: filler(300, "p")}, {Text: "invoice " + filler(300, "q")}, {Text: filler(300, "r")}}, []string{"invoice"})
	if !strings.HasPrefix(got, "… invoice") || !strings.HasSuffix(got, "…") {
		t.Fatalf("second passage: %q", got)
	}
	// Empty first passage, no match: the first passage with text.
	got = snippet([]Passage{{Text: ""}, {Text: "Second starts here. " + filler(400, "z")}}, []string{"none"})
	if !strings.HasPrefix(got, "Second starts here.") {
		t.Fatalf("empty first: %q", got)
	}
}
