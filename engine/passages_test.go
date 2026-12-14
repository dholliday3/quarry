package engine

import (
	"strings"
	"testing"

	"github.com/dholliday3/quarry/model"
)

func TestEveryPassageVectorCarriesTitleAndSource(t *testing.T) {
	body := strings.Repeat("alpha ", 300) + strings.Repeat("omega ", 300)
	texts, inputs := passagesFor(model.Source{Kind: "slack"}, "  Launch   plan ", body)
	if len(texts) < 2 || len(texts) != len(inputs) {
		t.Fatalf("want several passages with one input each, got %d texts and %d inputs", len(texts), len(inputs))
	}
	if !strings.HasPrefix(texts[0], "Launch plan alpha") {
		t.Errorf("first passage should start with the title: %.40q", texts[0])
	}
	last := len(texts) - 1
	if strings.Contains(texts[last], "Launch") {
		t.Errorf("later passages should not repeat the title in stored text")
	}
	for i, in := range inputs {
		if !strings.HasPrefix(in, "Launch plan - Slack ") {
			t.Errorf("input %d lacks the title and source: %.40q", i, in)
		}
	}
}

func TestPushSourcesKeepTheOldFirstPassage(t *testing.T) {
	// Single-passage documents from push sources embed exactly as before,
	// so cached vectors (and BEIR runs) stay valid.
	texts, inputs := passagesFor(model.Source{Kind: "push", Name: "bench"}, "Title", "some body text")
	if len(texts) != 1 || texts[0] != "Title some body text" || inputs[0] != texts[0] {
		t.Fatalf("got texts %q inputs %q", texts, inputs)
	}
}

func TestTitleOnlyDocumentHasOnePassage(t *testing.T) {
	texts, inputs := passagesFor(model.Source{Kind: "google_drive"}, "Budget", "")
	if len(texts) != 1 || texts[0] != "Budget" || inputs[0] != "Budget - Google Drive" {
		t.Fatalf("got texts %q inputs %q", texts, inputs)
	}
}

func TestLongTitlesAreCutOnARuneBoundary(t *testing.T) {
	title := strings.Repeat("é", 400)
	_, inputs := passagesFor(model.Source{Kind: "files"}, title, "body")
	if !strings.HasSuffix(inputs[0], " - File body") || len(inputs[0]) > maxContextBytes+20 {
		t.Fatalf("bad input %q", inputs[0][len(inputs[0])-30:])
	}
	if !strings.HasPrefix(inputs[0], "éé") {
		t.Fatal("title should lead the input")
	}
}
