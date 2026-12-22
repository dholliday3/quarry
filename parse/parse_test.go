package parse

import (
	"archive/zip"
	"bytes"
	"strings"
	"testing"
)

func zipOf(t *testing.T, files map[string]string) []byte {
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for name, body := range files {
		f, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		f.Write([]byte(body))
	}
	w.Close()
	return buf.Bytes()
}

func TestHTMLDropsScriptsAndKeepsBlocks(t *testing.T) {
	got := HTML(`<html><head><style>x{}</style><script>alert(1)</script></head><body><h1>Title</h1><p>One &amp; two</p><p>Three</p></body></html>`)
	if got != "Title\n\nOne & two\n\nThree" {
		t.Fatalf("got %q", got)
	}
}

func TestDocx(t *testing.T) {
	doc := zipOf(t, map[string]string{"word/document.xml": `<w:document xmlns:w="w"><w:body><w:p><w:r><w:t>Hello</w:t></w:r><w:r><w:t xml:space="preserve"> world</w:t></w:r></w:p><w:p><w:r><w:t>Second</w:t></w:r></w:p></w:body></w:document>`})
	got, err := Extract("a.docx", doc)
	if err != nil || got != "Hello world\nSecond" {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestPptxSlidesInOrder(t *testing.T) {
	slide := func(s string) string {
		return `<p:sld xmlns:a="a" xmlns:p="p"><a:p><a:r><a:t>` + s + `</a:t></a:r></a:p></p:sld>`
	}
	doc := zipOf(t, map[string]string{"ppt/slides/slide10.xml": slide("ten"), "ppt/slides/slide2.xml": slide("two")})
	got, err := Extract("deck.pptx", doc)
	if err != nil || got != "two\n\nten" {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestXlsxSharedStrings(t *testing.T) {
	doc := zipOf(t, map[string]string{
		"xl/sharedStrings.xml":     `<sst><si><t>Region</t></si><si><t>North</t></si></sst>`,
		"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c t="s"><v>0</v></c><c><v>2024</v></c></row><row><c t="s"><v>1</v></c><c><v>42</v></c></row></sheetData></worksheet>`,
	})
	got, err := Extract("book.xlsx", doc)
	if err != nil || got != "Region\t2024\nNorth\t42" {
		t.Fatalf("got %q %v", got, err)
	}
}

// Dates and times come out as such, whichever way their style says so; other
// numbers, elapsed times among them, stay as they are.
func TestXlsxDates(t *testing.T) {
	doc := zipOf(t, map[string]string{
		"xl/styles.xml": `<styleSheet><numFmts><numFmt numFmtId="164" formatCode="[$-409]mmm\ d&quot; of &quot;yyyy h:mm"/>` +
			`<numFmt numFmtId="165" formatCode="[h]:mm"/><numFmt numFmtId="166" formatCode="0.0&quot; days&quot;"/></numFmts>` +
			`<cellStyleXfs><xf numFmtId="14"/></cellStyleXfs><cellXfs><xf numFmtId="0"/><xf numFmtId="14"/><xf numFmtId="164"/>` +
			`<xf numFmtId="165"/><xf numFmtId="166"/><xf numFmtId="20"/></cellXfs></styleSheet>`,
		"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c s="0"><v>46357</v></c><c s="1"><v>46357</v></c><c s="2"><v>46357.5625</v></c>` +
			`<c s="3"><v>1.5</v></c><c s="4"><v>2.5</v></c><c s="5"><v>0.75</v></c></row></sheetData></worksheet>`,
	})
	got, err := Extract("book.xlsx", doc)
	if want := "46357\t2026-12-01\t2026-12-01 13:30\t1.5\t2.5\t18:00"; err != nil || got != want {
		t.Fatalf("got %q %v, want %q", got, err, want)
	}
}

// Numbers read as a sheet shows them, however the program that wrote the file
// stored them.
func TestXlsxNumbers(t *testing.T) {
	for stored, want := range map[string]string{"12000": "12000", "12000.0": "12000", "1.2E7": "12000000", "0.30000000000000004": "0.3",
		"-2.50": "-2.5", "1e-05": "0.00001", "1E+300": "1E+300", "0012": "0012", "n/a.": "n/a.", "12345678901234567890": "12345678901234567890"} {
		doc := zipOf(t, map[string]string{"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c><v>` + stored + `</v></c></row></sheetData></worksheet>`})
		if got, err := Extract("book.xlsx", doc); err != nil || got != want {
			t.Errorf("%s: got %q %v, want %q", stored, got, err, want)
		}
	}
}

func TestUnsupportedAndTooLarge(t *testing.T) {
	if _, err := Extract("a.exe", nil); err == nil {
		t.Fatal("exe should be unsupported")
	}
	if _, err := Extract("a.txt", make([]byte, MaxFileBytes+1)); err == nil {
		t.Fatal("expected too large")
	}
}

func TestNormalizeCapsAndCollapses(t *testing.T) {
	if got := Normalize("a\r\n\n\n\nb  \n"); got != "a\n\nb" {
		t.Fatalf("got %q", got)
	}
	big := strings.Repeat("é", MaxTextBytes)
	if got := Normalize(big); len(got) > MaxTextBytes {
		t.Fatal("not capped")
	}
}

func TestNULAndUTF16(t *testing.T) {
	if got, _ := Extract("a.txt", []byte("a\x00b")); got != "ab" {
		t.Fatalf("got %q", got)
	}
	le := []byte{0xFF, 0xFE, 'h', 0, 'i', 0}
	if got, _ := Extract("u.txt", le); got != "hi" {
		t.Fatalf("got %q", got)
	}
}

func TestXlsxSharedStringExpansionIsCapped(t *testing.T) {
	big := strings.Repeat("x", 64<<10)
	var cells strings.Builder
	for range 8000 {
		cells.WriteString(`<c t="s"><v>0</v></c>`)
	}
	doc := zipOf(t, map[string]string{
		"xl/sharedStrings.xml":     `<sst><si><t>` + big + `</t></si></sst>`,
		"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row>` + cells.String() + `</row></sheetData></worksheet>`,
	})
	got, err := Extract("bomb.xlsx", doc)
	if err != nil || len(got) > MaxTextBytes {
		t.Fatalf("len %d err %v", len(got), err)
	}
}

// Office parts are streamed: a part many times larger than one token may
// be is read in full, and a single token too large ends the part with the
// text before it kept.
func TestLargeOfficePartsStream(t *testing.T) {
	defer func(n int) { maxToken = n }(maxToken)
	maxToken = 64 << 10
	const para = `<w:p><w:r><w:t>clause</w:t></w:r></w:p>`
	n := 20 * maxToken / len(para)
	doc := zipOf(t, map[string]string{"word/document.xml": `<w:document xmlns:w="w"><w:body>` +
		strings.Repeat(para, n) + `</w:body></w:document>`})
	got, err := Extract("big.docx", doc)
	if err != nil || strings.Count(got, "clause") != n {
		t.Fatalf("large part: %d of %d paragraphs, %v", strings.Count(got, "clause"), n, err)
	}

	// A tag larger than maxToken: decoding stops there rather than
	// buffering it, and the text before it is kept.
	huge := `<w:document xmlns:w="w"><w:body><w:p><w:r><w:t>first</w:t></w:r></w:p><w:p x="` +
		strings.Repeat("x", 2*maxToken) + `"><w:r><w:t>second</w:t></w:r></w:p></w:body></w:document>`
	got, err = Extract("huge.docx", zipOf(t, map[string]string{"word/document.xml": huge}))
	if err != nil || got != "first" {
		t.Fatalf("a token too large: %q, %v", got, err)
	}

	const row = `<row><c t="s"><v>0</v></c><c><v>42</v></c></row>`
	rows := 20 * maxToken / len(row)
	got, err = Extract("book.xlsx", zipOf(t, map[string]string{
		"xl/sharedStrings.xml":     `<sst><si><t>North</t></si></sst>`,
		"xl/worksheets/sheet1.xml": `<worksheet><sheetData>` + strings.Repeat(row, rows) + `</sheetData></worksheet>`,
	}))
	if err != nil || strings.Count(got, "North\t42") != rows {
		t.Fatalf("large sheet: %d of %d rows, %v", strings.Count(got, "North\t42"), rows, err)
	}
}

// parse.max_file_bytes and parse.max_text_bytes.
func TestSetLimits(t *testing.T) {
	defer SetLimits(DefaultMaxFileBytes, DefaultMaxTextBytes)
	SetLimits(100, 10)
	if _, err := Extract("a.txt", make([]byte, 101)); err == nil {
		t.Error("a file over the set size was read")
	}
	got, err := Extract("a.txt", []byte(strings.Repeat("word ", 10)))
	if err != nil || len(got) > 10 {
		t.Errorf("text %q (%d bytes), %v; want at most 10 bytes", got, len(got), err)
	}
}

// Normalized text normalizes to itself, also where the cap cuts it: a cut
// that leaves a line's trailing blanks, a blank line or the start of a
// line of only spaces must not leave them for a second pass to trim (a
// rewrite from stored text would then hash differently).
func TestNormalizeIsIdempotent(t *testing.T) {
	defer SetLimits(DefaultMaxFileBytes, DefaultMaxTextBytes)
	SetLimits(DefaultMaxFileBytes, 64)
	line := strings.Repeat("x", 60)
	for _, text := range []string{
		line + "\n\nmore text",             // cut after the newlines
		line + "  \tmore",                  // cut in trailing blanks
		line + "\n  \u00a0 \u00a0\nnext",   // cut in a line of spaces
		line + "ab\ncd",                    // cut after a newline
		strings.Repeat("é", 40),            // cut in a rune
		line + "\r\n\r\nafter",             // CRLF
		"short\n\n\n  text  \n",            // not cut at all
		"a\r\r\nb\r\n\r\r\nc",              // a CR before a CRLF
		strings.Repeat("a b\n\n", 30),      // cut anywhere in a pattern
		strings.Repeat("ab  \n \n", 30),    // with trailing blanks
		strings.Repeat("\u3000x \n", 30),   // ideographic spaces
		strings.Repeat("ab\u00a0\n\n", 30), // a no-break space ending each line
	} {
		for cut := 0; cut < 12; cut++ {
			in := text[min(cut, len(text)):]
			once := Normalize(in)
			if len(once) > 64 {
				t.Errorf("%q: %d bytes, over the cap", in, len(once))
			}
			if twice := Normalize(once); twice != once {
				t.Errorf("%q: %q, then %q", in, once, twice)
			}
		}
	}
	SetLimits(DefaultMaxFileBytes, DefaultMaxTextBytes)
	// At the real cap, as reported: 4194304 bytes, then 4194301.
	big := strings.Repeat("x", MaxTextBytes-2) + "\n\n" + strings.Repeat("y", 10)
	if once := Normalize(big); Normalize(once) != once {
		t.Errorf("at %d bytes: %d, then %d", MaxTextBytes, len(once), len(Normalize(once)))
	}
}
