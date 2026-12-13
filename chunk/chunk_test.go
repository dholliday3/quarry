package chunk

import (
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestShortTextIsOneChunk(t *testing.T) {
	got := Words("a b  c\n d", 10, 2, MaxBytes)
	if len(got) != 1 || got[0] != "a b c d" {
		t.Fatalf("got %q", got)
	}
}

func TestLongTextOverlaps(t *testing.T) {
	var w []string
	for i := range 25 {
		w = append(w, strconv.Itoa(i))
	}
	got := Words(strings.Join(w, " "), 10, 2, MaxBytes)
	if len(got) != 3 || !strings.HasSuffix(got[0], "8 9") || !strings.HasPrefix(got[1], "8 9") || !strings.HasSuffix(got[2], "24") {
		t.Fatalf("got %q", got)
	}
}

func TestEmptyTextHasNoChunks(t *testing.T) {
	if got := Words("   ", 10, 2, MaxBytes); len(got) != 0 {
		t.Fatalf("got %q", got)
	}
}

func TestTextWithoutSpacesIsSplitByBytes(t *testing.T) {
	text := strings.Repeat("領収書は三十日以内に提出。", 1000)
	got := Text(text)
	if strings.Join(got, "") != text {
		t.Fatal("splitting lost or repeated text")
	}
	for _, c := range got {
		if len(c) > MaxBytes || !utf8.ValidString(c) {
			t.Fatalf("chunk of %d bytes, valid UTF-8: %v", len(c), utf8.ValidString(c))
		}
	}
}

func TestLongWordsStayUnderTheByteLimitAndKeepEveryWord(t *testing.T) {
	var w []string
	for i := range 60 {
		w = append(w, strings.Repeat("x", i%25+1)+strconv.Itoa(i))
	}
	got := Words(strings.Join(w, " "), 10, 4, 40)
	seen := map[string]bool{}
	for _, c := range got {
		if len(c) > 40 {
			t.Fatalf("%d bytes: %q", len(c), c)
		}
		for _, x := range strings.Fields(c) {
			seen[x] = true
		}
	}
	if len(seen) != len(w) {
		t.Fatalf("%d of %d words survived", len(seen), len(w))
	}
}
