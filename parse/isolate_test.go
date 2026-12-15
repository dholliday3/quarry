package parse

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"
)

// pdfChildArg makes the test binary act as the PDF child.
const pdfChildArg = "parse-test-extract-pdf"

// childHogArg makes the test binary a child that sets its limits as the
// PDF child does, then allocates until it is stopped, and reports how far
// it got; childTextArg one that reports the text limit it was given.
const (
	childHogArg  = "parse-test-hog"
	childTextArg = "parse-test-text-limit"
)

var sink [][]byte

func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == childHogArg {
		if _, err := childSetup(); err != nil {
			os.Exit(1)
		}
		debug.SetMemoryLimit(math.MaxInt64) // as if the parser ignored it
		for i := 1; i <= 64; i++ {
			b := make([]byte, 64<<20)
			for j := 0; j < len(b); j += 4096 {
				b[j] = 1
			}
			sink = append(sink, b)
			fmt.Fprintln(os.Stdout, i*64)
		}
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == childTextArg {
		if _, err := childSetup(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Print(MaxTextBytes)
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == pdfChildArg {
		if err := PDFChild(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// onePagePDF builds a one-page PDF holding text.
func onePagePDF(text string) []byte {
	content := fmt.Sprintf("BT /F1 12 Tf 72 700 Td (%s) Tj ET", text)
	objects := []string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
		"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
		fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", len(content), content),
	}
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, len(objects))
	for i, o := range objects {
		offsets[i] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, o)
	}
	xref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(objects)+1)
	for _, off := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(objects)+1, xref)
	return b.Bytes()
}

func TestIsolatedPDF(t *testing.T) {
	defer func(f func([]byte) (string, error)) { PDF = f }(PDF)
	if err := IsolatePDF(pdfChildArg); err != nil {
		t.Fatal(err)
	}
	got, err := Extract("a.pdf", onePagePDF("read in a child process"))
	if err != nil || !strings.Contains(got, "read in a child process") {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := Extract("b.pdf", []byte("%PDF-1.4 not really")); err == nil {
		t.Error("a broken PDF fails in the child")
	}
}

// parse.pdf_timeout_secs and parse.pdf_memory_bytes reach the child.
func TestPDFLimits(t *testing.T) {
	defer func(f func([]byte) (string, error)) { PDF = f }(PDF)
	defer SetPDFLimits(DefaultPDFMemory, DefaultPDFTimeout)
	SetPDFLimits(DefaultPDFMemory, time.Nanosecond)
	if err := IsolatePDF(pdfChildArg); err != nil {
		t.Fatal(err)
	}
	if _, err := Extract("a.pdf", onePagePDF("slow")); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("a PDF past the time limit: %v", err)
	}
	// A child given a bad limit fails rather than running unlimited.
	t.Setenv(childLimits, "lots,1,1")
	if err := PDFChild(); err == nil {
		t.Error("the child accepted a bad limit")
	}
}

// A small PDF parses every time at the smallest memory limit allowed: the
// limit is on memory the child uses, not on address space the Go runtime
// reserves, which made small limits fail at random.
func TestPDFAtTheMinimumMemoryLimit(t *testing.T) {
	defer func(f func([]byte) (string, error)) { PDF = f }(PDF)
	defer SetPDFLimits(DefaultPDFMemory, DefaultPDFTimeout)
	SetPDFLimits(MinPDFMemory, DefaultPDFTimeout)
	if err := IsolatePDF(pdfChildArg); err != nil {
		t.Fatal(err)
	}
	pdf := onePagePDF("small enough")
	for i := range 20 {
		if got, err := Extract("a.pdf", pdf); err != nil || !strings.Contains(got, "small enough") {
			t.Fatalf("run %d: %q, %v", i, got, err)
		}
	}
}

// The child's memory cap holds even when the Go heap limit does not: an
// allocation past the limit (plus the runtime's room) fails.
func TestPDFChildMemoryIsCapped(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("RLIMIT_DATA is enforced on Linux")
	}
	cmd := exec.Command(os.Args[0], childHogArg)
	cmd.Env = []string{"GOMAXPROCS=2", fmt.Sprintf("%s=%d,%d,%d", childLimits, MinPDFMemory, DefaultMaxFileBytes, DefaultMaxTextBytes)}
	out, err := cmd.Output()
	if err == nil {
		t.Fatalf("the child allocated 4 GiB under a %d MiB limit", MinPDFMemory>>20)
	}
	lines := strings.Fields(string(out))
	got := 0
	if len(lines) > 0 {
		got, _ = strconv.Atoi(lines[len(lines)-1])
	}
	if limit := (MinPDFMemory + pdfRuntimeOverhead) >> 20; got > limit {
		t.Errorf("the child allocated %d MiB under a cap of %d MiB", got, limit)
	}
}

// parse.max_text_bytes reaches the PDF child.
func TestPDFChildGetsTheTextLimit(t *testing.T) {
	cmd := exec.Command(os.Args[0], childTextArg)
	cmd.Env = []string{fmt.Sprintf("%s=%d,%d,%d", childLimits, DefaultPDFMemory, DefaultMaxFileBytes, 12345)}
	out, err := cmd.Output()
	if err != nil || string(out) != "12345" {
		t.Fatalf("the child's text limit: %q, %v", out, err)
	}
	// And the parent passes it.
	defer func(f func([]byte) (string, error)) { PDF = f }(PDF)
	defer SetLimits(DefaultMaxFileBytes, DefaultMaxTextBytes)
	SetLimits(DefaultMaxFileBytes, 10)
	if err := IsolatePDF(pdfChildArg); err != nil {
		t.Fatal(err)
	}
	got, err := Extract("a.pdf", onePagePDF("a sentence well past ten bytes"))
	if err != nil || len(got) > 10 {
		t.Errorf("text past parse.max_text_bytes: %q, %v", got, err)
	}
}
