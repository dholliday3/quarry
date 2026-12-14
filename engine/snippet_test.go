package engine

import (
	"strings"
	"testing"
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
	if len(got) > snippetBudget+200 || !strings.HasPrefix(got, "…") || !strings.HasSuffix(got, "…") {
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
	if !strings.HasPrefix(got, "Opening words.") || len(got) > snippetBudget+200 {
		t.Fatalf("no match: %q", got)
	}

	// Short documents are shown whole.
	if got := snippet([]Passage{{Text: "Short  text."}, {Text: "More."}}, []string{"text"}); got != "Short text. … More." {
		t.Fatalf("short: %q", got)
	}
	if snippet(nil, []string{"a"}) != "" {
		t.Fatal("no passages")
	}
}
