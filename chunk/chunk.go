// Package chunk splits document text into overlapping passages.
package chunk

import "strings"

const (
	WordsPerChunk = 400
	OverlapWords  = 50
)

// Words splits text into chunks of size words that overlap by overlap words.
func Words(text string, size, overlap int) []string {
	if size <= overlap {
		panic("chunk size must exceed overlap")
	}
	words := strings.Fields(text)
	if len(words) == 0 {
		return nil
	}
	var out []string
	for start := 0; ; start += size - overlap {
		end := min(start+size, len(words))
		out = append(out, strings.Join(words[start:end], " "))
		if end == len(words) {
			return out
		}
	}
}

// Text uses the default sizes.
func Text(text string) []string { return Words(text, WordsPerChunk, OverlapWords) }
