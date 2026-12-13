// Package chunk splits document text into overlapping passages.
package chunk

import (
	"strings"
	"unicode/utf8"
)

const (
	// WordsPerChunk keeps an English passage near 350 tokens, inside the
	// 512 that common open embedding models (bge, e5, MiniLM) accept.
	WordsPerChunk = 256
	OverlapWords  = 32
	// MaxBytes keeps a chunk within the 8,191 tokens OpenAI's embedding
	// models accept: a token is at least one byte. Only text with few spaces
	// (Japanese, minified data) reaches it before WordsPerChunk.
	MaxBytes = 8191
)

// Words splits text into chunks of at most size words and maxBytes bytes,
// that overlap by overlap words, or by fewer when the words are long.
func Words(text string, size, overlap, maxBytes int) []string {
	if size <= overlap {
		panic("chunk size must exceed overlap")
	}
	var out []string
	var cur []string
	bytes, fresh := 0, 0
	emit := func() {
		out = append(out, strings.Join(cur, " "))
		// Carry at most half a chunk's bytes, so every chunk moves forward.
		from := len(cur)
		for bytes = 0; len(cur)-from < overlap && from > 0 && bytes+len(cur[from-1])+1 <= maxBytes/2; {
			from--
			bytes += len(cur[from]) + 1
		}
		cur, fresh = append([]string(nil), cur[from:]...), 0
	}
	for _, field := range strings.Fields(text) {
		for field != "" {
			var word string
			word, field = cut(field, maxBytes)
			if fresh > 0 && (len(cur) == size || bytes+len(word) > maxBytes) {
				emit()
			}
			if bytes+len(word) > maxBytes {
				cur, bytes = nil, 0
			}
			cur = append(cur, word)
			bytes += len(word) + 1
			fresh++
		}
	}
	if fresh > 0 {
		out = append(out, strings.Join(cur, " "))
	}
	return out
}

// cut splits s after at most n bytes, between characters.
func cut(s string, n int) (string, string) {
	if len(s) <= n {
		return s, ""
	}
	for n > 1 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n], s[n:]
}

// Text uses the default sizes.
func Text(text string) []string { return Words(text, WordsPerChunk, OverlapWords, MaxBytes) }
