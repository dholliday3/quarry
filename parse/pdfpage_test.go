package parse

import (
	"bytes"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

// pdfOf builds a one-page PDF with this content and font F1, defined by
// objects 4 and on.
func pdfOf(content string, fonts ...string) []byte {
	objects := append([]string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents %d 0 R >>", 4+len(fonts)),
	}, fonts...)
	objects = append(objects, fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", len(content), content))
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

// Words and lines come from where the glyphs are, whichever operators put
// them there: a kerned word stays whole, words parted only by a gap stay
// apart, and each line is a line.
func TestPDFWordsAndLines(t *testing.T) {
	helvetica := []string{"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"}
	// Every glyph is half the font size wide.
	half := []string{"<< /Type /Font /Subtype /Type1 /BaseFont /X /FirstChar 0 /Widths [" + strings.Repeat("500 ", 128) + "] >>"}
	// Glyphs take two bytes, 600 thousandths wide except the l, at 200.
	const letters = "1 begincodespacerange <0000> <ffff> endcodespacerange 1 beginbfrange <0061> <007a> <0061> endbfrange"
	wide := []string{
		"<< /Type /Font /Subtype /Type0 /BaseFont /X /Encoding /Identity-H /DescendantFonts [5 0 R] /ToUnicode 6 0 R >>",
		"<< /Type /Font /Subtype /CIDFontType2 /BaseFont /X /DW 600 /W [97 [600 600] 108 108 200] >>",
		fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", len(letters), letters),
	}
	for name, c := range map[string]struct {
		content, want string
		fonts         []string
	}{
		"kerning inside words": {"BT /F1 12 Tf 72 700 Td [(En)10(ter)-5(prise)-250(pla)3(n)] TJ ET", "Enterprise plan", helvetica},
		"lines by Td, T* and quote": {"BT /F1 12 Tf 14 TL 72 700 Td (one) Tj 0 -14 Td (two) Tj T* (three) Tj (four) ' ET",
			"one\ntwo\nthree\nfour", helvetica},
		"a superscript and a scaled, flipped page": {"q 0.5 0 0 -0.5 0 792 cm BT /F1 24 Tf 1 0 0 -1 144 200 Tm (mc) Tj /F1 14 Tf 0 8 Td 24 0 Td (2) Tj ET Q",
			"mc2", half},
		"words placed one by one": {"BT /F1 12 Tf 1 0 0 1 72 700 Tm (will) Tj 1 0 0 1 99 700 Tm (it) Tj 1 0 0 1 114 700 Tm (fit) Tj ET", "will it fit", half},
		// Helvetica's narrow letters end well before a guess says they do.
		"words placed one by one, of unknown widths": {"BT /F1 12 Tf 1 0 0 1 72 700 Tm (will) Tj 1 0 0 1 91.3 700 Tm (it) Tj 9.3 0 Td (fit) Tj ET", "will it fit", helvetica},
		// "all" ends 12 points on, where the next run starts: one word.
		"two-byte glyphs placed run by run": {"BT /F1 12 Tf 1 0 0 1 72 700 Tm <0061006c006c> Tj 1 0 0 1 84 700 Tm <00610061> Tj 1 0 0 1 102 700 Tm <0061> Tj ET",
			"allaa a", wide},
		"text with no font set": {"q /F1 12 Tf BT 72 700 Td (one) Tj ET Q BT 72 600 Td (two) Tj ET", "one\ntwo", helvetica},
		"widths that can't be read": {"BT /F1 12 Tf 72 700 Td (Enterprise plan) Tj ET", "Enterprise plan",
			[]string{"<< /Type /Font /Subtype /Type1 /BaseFont /X /FirstChar 32 /Widths 5 0 R >>", ") damaged"}},
	} {
		got, err := Extract("a.pdf", pdfOf(c.content, c.fonts...))
		if err != nil || got != c.want {
			t.Errorf("%s: got %q %v, want %q", name, got, err, c.want)
		}
	}
}

// A small file can't make the reader work or remember without end: state
// saved over and over, and widths listed for every glyph again and again.
func TestPDFCraftedToExhaust(t *testing.T) {
	for name, c := range map[string]struct {
		content string
		fonts   []string
	}{
		"saved state": {strings.Repeat("q\n", 1_000_000) + "BT /F1 12 Tf 72 700 Td (hello) Tj ET",
			[]string{"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"}},
		"widths": {"BT /F1 12 Tf 72 700 Td (hell) Tj ET", []string{
			"<< /Type /Font /Subtype /Type0 /BaseFont /X /DescendantFonts [5 0 R] >>",
			"<< /Type /Font /Subtype /CIDFontType2 /BaseFont /X /W [" + strings.Repeat("0 65535 1 ", 20_000) + "] >>"}},
	} {
		file := pdfOf(c.content, c.fonts...)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		got, err := PDFInProcess(file)
		took := time.Since(start)
		runtime.ReadMemStats(&after)
		if used := (after.TotalAlloc - before.TotalAlloc) >> 20; err != nil || !strings.HasPrefix(got, "hell") || used > 200 || took > 10*time.Second {
			t.Errorf("%s: %q %v, %d MiB, %v", name, got, err, used, took)
		}
	}
}
