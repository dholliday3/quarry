// Package spaceless makes text in scripts written without spaces between
// words (Japanese, Chinese, Thai and others) searchable by keyword. The
// indexes take what stands between two spaces for a word, so a Japanese
// sentence would be one word that no question matches. Each run of such
// characters is cut into overlapping pairs instead: 返金ポリシー is found by
// 返金, 金ポ, ポリ and so on, with no dictionary, in the index as in the
// question. Korean has spaces, but glues particles to its words, so it is
// treated the same.
package spaceless

import (
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// ranges are the scripts' characters. PostgresClass has the same ones.
var ranges = &unicode.RangeTable{
	R16: []unicode.Range16{
		{Lo: 0x0E00, Hi: 0x0EFF, Stride: 1}, // Thai, Lao
		{Lo: 0x1000, Hi: 0x109F, Stride: 1}, // Myanmar
		{Lo: 0x1100, Hi: 0x11FF, Stride: 1}, // Hangul, decomposed
		{Lo: 0x1780, Hi: 0x17FF, Stride: 1}, // Khmer
		{Lo: 0x3005, Hi: 0x3007, Stride: 1}, // 々〆〇
		{Lo: 0x3040, Hi: 0x30FF, Stride: 1}, // Hiragana, Katakana
		{Lo: 0x3400, Hi: 0x4DBF, Stride: 1}, // Han, extension A
		{Lo: 0x4E00, Hi: 0x9FFF, Stride: 1}, // Han
		{Lo: 0xAC00, Hi: 0xD7AF, Stride: 1}, // Hangul
		{Lo: 0xF900, Hi: 0xFAFF, Stride: 1}, // Han, compatibility
		{Lo: 0xFF66, Hi: 0xFF9F, Stride: 1}, // Katakana, half width
	},
	R32: []unicode.Range32{{Lo: 0x20000, Hi: 0x323AF, Stride: 1}}, // Han, extensions B to H
}

// PostgresClass is a regular expression for Postgres that matches any of
// these characters.
const PostgresClass = `[\u0E00-\u0EFF\u1000-\u109F\u1100-\u11FF\u1780-\u17FF\u3005-\u3007\u3040-\u30FF\u3400-\u4DBF\u4E00-\u9FFF\uAC00-\uD7AF\uF900-\uFAFF\uFF66-\uFF9F\U00020000-\U000323AF]`

func in(r rune) bool {
	// 30FB, the middle dot, is punctuation: ジョン・スミス is two words.
	return r >= 0x0E00 && r != 0x30FB && unicode.Is(ranges, r)
}

// Has reports whether s holds any character of these scripts.
func Has(s string) bool { return strings.IndexFunc(s, in) >= 0 }

// Index returns what to index for s beside its own words: the pairs of each
// run, separated by spaces, or "" when s has none. Han characters are words
// by themselves too, so each is also given alone. Words of other scripts
// that touch a run, as in iPhoneの設定, are given apart from it.
func Index(s string) string {
	if !Has(s) {
		return ""
	}
	return strings.Join(pieces(composed(s), true), " ")
}

// composed gives characters one form, however they were typed: macOS stores
// ガ as カ and a mark, and Korean syllables as their letters.
func composed(s string) string { return norm.NFKC.String(s) }

// Query returns the terms to look for in what Index gave, each once, in the
// order of the query: those of each run of these scripts, and the other words
// that touch one. Pairs of Hiragana, which are mostly grammar, come last, so
// they are the ones to go when there are too many. The words that stand alone
// are rest; they may touch a run in a text.
func Query(s string) (terms []string, rest string) {
	if !Has(s) {
		return nil, s
	}
	s = composed(s)
	var plain []string
	for _, w := range strings.FieldsFunc(s, notWord) {
		if !Has(w) {
			plain = append(plain, w)
		}
	}
	seen := map[string]bool{}
	var grammar []string
	for _, p := range pieces(s, false) {
		if seen[p] {
			continue
		}
		seen[p] = true
		if IsHiragana(p) {
			grammar = append(grammar, p)
		} else {
			terms = append(terms, p)
		}
	}
	return append(terms, grammar...), strings.Join(plain, " ")
}

// IsHiragana reports whether s is all Hiragana.
func IsHiragana(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return !unicode.Is(unicode.Hiragana, r) })
}

// MaxWord is the longest word of another script worth indexing, in bytes.
// Postgres refuses a term over 2 KB.
const MaxWord = 200

func notWord(r rune) bool {
	return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r) && !in(r)
}

// pieces cuts the words of s that hold a run.
func pieces(s string, index bool) []string {
	var out []string
	for w := range strings.FieldsFuncSeq(s, notWord) {
		if !Has(w) {
			continue
		}
		rs := []rune(strings.ToLower(w))
		for i := 0; i < len(rs); {
			j := i + 1
			for j < len(rs) && in(rs[j]) == in(rs[i]) {
				j++
			}
			run := rs[i:j]
			i = j
			if !in(run[0]) {
				if w := string(run); len(w) <= MaxWord {
					out = append(out, w)
				}
				continue
			}
			for k, r := range run {
				if len(run) == 1 || index && unicode.Is(unicode.Han, r) {
					out = append(out, string(r))
				}
				if k+1 < len(run) {
					out = append(out, string(run[k:k+2]))
				}
			}
		}
	}
	return out
}
