package engine

import (
	"math"
	"slices"
	"testing"
)

func TestMissingWords(t *testing.T) {
	for _, c := range []struct {
		query string
		texts []string
		want  []string
	}{
		{"How do I get a refund?", []string{"Refunds are paid in 5 days"}, nil},
		{"zebra migration patterns", []string{"Database migrations"}, []string{"zebra", "patterns"}},
		{"what is the policy on policies", []string{"Policy"}, nil},
		{"planning the offsite", []string{"We planned an off-site"}, []string{"offsite"}},
		{"ERR-4471 err", []string{"see err 4471"}, nil},
		{"the and of", []string{""}, nil},
		{"Größe résumé", []string{"GRÖSSE größe"}, []string{"résumé"}},
	} {
		var texts []terms
		for _, s := range c.texts {
			texts = append(texts, termsOf(s))
		}
		if got := missingFrom(queryWords(c.query), texts...); !slices.Equal(got, c.want) {
			t.Errorf("%q in %q: missing %q, want %q", c.query, c.texts, got, c.want)
		}
	}
}

func TestNewestFirstKeepsDifferentDocuments(t *testing.T) {
	notes := func(at int64, title, text string) Result {
		return Result{Title: title, UpdatedAt: at, Passages: []Passage{{Text: text}}, body: termsOf(text)}
	}
	for name, rs := range map[string][]Result{
		"same title, other text": {
			notes(1, "Meeting notes", "Hiring plan: two engineers and one designer for the mobile team by spring."),
			notes(9, "Meeting notes", "Customer visit: warehouse tour, late invoices and barcode scanners were raised.")},
		"other title, some shared words": {
			notes(1, "Refund policy", "Refunds for annual plans are paid within thirty days to the original card."),
			notes(9, "Travel policy", "Refunds for cancelled trains are paid within thirty days by the travel desk.")},
		"no date on one": {
			notes(0, "Refund policy", "Refunds for annual plans are paid within thirty days to the original card."),
			notes(9, "Refund policy", "Refunds for annual plans are paid within thirty days to the original card.")},
		"a series by date": {
			notes(1, "Weekly report 2025-03-07", "Status for the platform team. Highlights: Postgres ran out of disk on Tuesday and all writes failed. Risks: none. Next week: resize volumes."),
			notes(9, "Weekly report 2025-03-21", "Status for the platform team. Highlights: hired a designer. Risks: none. Next week: onboarding.")},
		"a series called update": {
			notes(1, "Weekly update 2025-03-07", "Status for the platform team. Highlights: Postgres ran out of disk on Tuesday and all writes failed. Risks: none. Next week: resize volumes."),
			notes(9, "Weekly update 2025-03-21", "Status for the platform team. Highlights: hired a designer. Risks: none. Next week: onboarding.")},
		"two products": {
			notes(1, "Refund rules: plan 1", "Starter customers can get their money back within 14 days if they write to support."),
			notes(9, "Refund rules: plan 2", "Enterprise customers cannot get their money back; write to support about credits.")},
	} {
		first := rs[0].Passages[0].Text
		if newestFirst(rs, termsOf("refund"), math.Inf(1)); rs[0].Passages[0].Text != first {
			t.Errorf("%s: reordered", name)
		}
	}
}
