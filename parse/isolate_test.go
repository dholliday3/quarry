package parse

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// pdfChildArg makes the test binary act as the PDF child.
const pdfChildArg = "parse-test-extract-pdf"

func TestMain(m *testing.M) {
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
	t.Setenv(childLimits, "lots,1")
	if err := PDFChild(); err == nil {
		t.Error("the child accepted a bad limit")
	}
}
