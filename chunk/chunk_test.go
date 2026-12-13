package chunk

import (
	"strconv"
	"strings"
	"testing"
)

func TestShortTextIsOneChunk(t *testing.T) {
	got := Words("a b  c\n d", 10, 2)
	if len(got) != 1 || got[0] != "a b c d" {
		t.Fatalf("got %q", got)
	}
}

func TestLongTextOverlaps(t *testing.T) {
	var w []string
	for i := range 25 {
		w = append(w, strconv.Itoa(i))
	}
	got := Words(strings.Join(w, " "), 10, 2)
	if len(got) != 3 || !strings.HasSuffix(got[0], "8 9") || !strings.HasPrefix(got[1], "8 9") || !strings.HasSuffix(got[2], "24") {
		t.Fatalf("got %q", got)
	}
}

func TestEmptyTextHasNoChunks(t *testing.T) {
	if got := Words("   ", 10, 2); len(got) != 0 {
		t.Fatalf("got %q", got)
	}
}
