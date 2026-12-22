// Package parse extracts text from files: plain text, HTML, PDF, and
// Office documents (Word, PowerPoint, Excel).
package parse

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path"
	"sort"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/ledongthuc/pdf"
	"golang.org/x/net/html"
)

// Defaults for MaxFileBytes and MaxTextBytes.
const (
	DefaultMaxFileBytes = 25 << 20
	DefaultMaxTextBytes = 4 << 20
)

// MaxFileBytes is the largest file Quarry reads, and MaxTextBytes caps
// the text kept from one document. SetLimits changes them, before any
// file is read.
var (
	MaxFileBytes = DefaultMaxFileBytes
	MaxTextBytes = DefaultMaxTextBytes
)

// SetLimits sets MaxFileBytes and MaxTextBytes (the parse.* settings).
// Call it at start, before anything reads a file: the limits are read
// without locking.
func SetLimits(maxFile, maxText int) {
	MaxFileBytes, MaxTextBytes = maxFile, maxText
	maxToken = 2 * maxText
}

const (
	// maxUnzipped caps what an Office file may expand to, as its parts
	// declare; archive/zip refuses a part that holds more than it declares.
	// Parts are streamed, so this bounds work, not memory.
	maxUnzipped = 200 << 20
)

// maxToken caps one XML token (a run of text, a tag) of an Office part:
// encoding/xml holds a whole token in memory before handing it over. Text
// past MaxTextBytes is not kept anyway. A variable for tests.
var maxToken = 2 * MaxTextBytes

var ErrTooLarge = errors.New("file is too large")

type extractor func([]byte) (string, error)

var byExt = map[string]extractor{}

func init() {
	for _, e := range []string{"md", "markdown", "mdx", "txt", "text", "rst", "csv", "tsv", "json", "yaml", "yml", "log"} {
		byExt[e] = plain
	}
	byExt["html"], byExt["htm"] = htmlText, htmlText
	byExt["pdf"] = func(b []byte) (string, error) { return PDF(b) }
	byExt["docx"] = office("word/document.xml", "word/header", "word/footer", "word/footnotes.xml")
	byExt["pptx"] = office("ppt/slides/slide", "ppt/notesSlides/notesSlide")
	byExt["xlsx"] = xlsx
}

// Ext returns a file name's lowercased extension without the dot.
func Ext(name string) string { return strings.ToLower(strings.TrimPrefix(path.Ext(name), ".")) }

// Supported reports whether Quarry can read the file type.
func Supported(name string) bool { _, ok := byExt[Ext(name)]; return ok }

// Extensions lists the readable file types.
func Extensions() []string {
	out := make([]string, 0, len(byExt))
	for e := range byExt {
		out = append(out, e)
	}
	sort.Strings(out)
	return out
}

// Extract reads a file's text by its extension.
func Extract(name string, data []byte) (string, error) {
	f, ok := byExt[Ext(name)]
	if !ok {
		return "", fmt.Errorf("unsupported file type %q", Ext(name))
	}
	if len(data) > MaxFileBytes {
		return "", ErrTooLarge
	}
	text, err := f(data)
	if err != nil {
		return "", fmt.Errorf("%s: %w", Ext(name), err)
	}
	return Normalize(text), nil
}

// Normalize makes text valid UTF-8, collapses blank runs and caps its size.
// Normalized text normalizes to itself: a cut at the cap can leave a
// line's trailing blanks, a blank line or part of a line of spaces, so the
// cut text is collapsed again (which only shortens it). A document
// rewritten from its stored text thus keeps its text, and its version.
func Normalize(text string) string {
	// Postgres text cannot hold NUL, and it never carries meaning here.
	text = strings.ReplaceAll(strings.ToValidUTF8(text, "\uFFFD"), "\x00", "")
	out := collapse(text)
	if len(out) > MaxTextBytes {
		out = out[:MaxTextBytes]
		for !utf8.ValidString(out) {
			out = out[:len(out)-1]
		}
		out = collapse(out)
	}
	return out
}

// collapse trims each line's trailing blanks, drops blank lines (keeping
// one empty line where a run of them was) and the text's leading and
// trailing ones. A carriage return ending a line goes too, so none is left
// before a newline for a second pass to read as a CRLF.
func collapse(text string) string {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	var b strings.Builder
	blank := 0
	for _, l := range lines {
		l = strings.TrimRight(l, " \t\r")
		if strings.TrimSpace(l) == "" {
			blank++
			continue
		}
		if b.Len() > 0 {
			if blank > 0 {
				b.WriteString("\n\n")
			} else {
				b.WriteByte('\n')
			}
		}
		blank = 0
		b.WriteString(l)
	}
	return b.String()
}

func plain(b []byte) (string, error) {
	switch {
	case len(b) >= 2 && b[0] == 0xFF && b[1] == 0xFE:
		return decodeUTF16(b[2:], false), nil
	case len(b) >= 2 && b[0] == 0xFE && b[1] == 0xFF:
		return decodeUTF16(b[2:], true), nil
	}
	return string(b), nil
}

func decodeUTF16(b []byte, bigEndian bool) string {
	u := make([]uint16, len(b)/2)
	for i := range u {
		if bigEndian {
			u[i] = uint16(b[2*i])<<8 | uint16(b[2*i+1])
		} else {
			u[i] = uint16(b[2*i+1])<<8 | uint16(b[2*i])
		}
	}
	return string(utf16.Decode(u))
}

var blockTags = map[string]bool{"p": true, "div": true, "br": true, "li": true, "tr": true, "h1": true, "h2": true,
	"h3": true, "h4": true, "h5": true, "h6": true, "section": true, "article": true, "pre": true, "blockquote": true, "table": true}

// HTML returns the visible text of an HTML document.
func HTML(s string) string {
	t, _ := htmlText([]byte(s))
	return Normalize(t)
}

func htmlText(b []byte) (string, error) {
	z := html.NewTokenizer(bytes.NewReader(b))
	var out strings.Builder
	skip := 0
	for {
		switch z.Next() {
		case html.ErrorToken:
			if z.Err() == io.EOF {
				return out.String(), nil
			}
			return out.String(), z.Err()
		case html.StartTagToken, html.SelfClosingTagToken:
			name, _ := z.TagName()
			n := string(name)
			if n == "script" || n == "style" || n == "noscript" {
				skip++
			} else if blockTags[n] {
				out.WriteByte('\n')
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			n := string(name)
			if (n == "script" || n == "style" || n == "noscript") && skip > 0 {
				skip--
			} else if blockTags[n] {
				out.WriteByte('\n')
			}
		case html.TextToken:
			if skip == 0 {
				out.Write(z.Text())
				if out.Len() > MaxTextBytes {
					return out.String(), nil
				}
			}
		}
	}
}

// PDF extracts a PDF's text. A crafted PDF can make the parser use far more
// memory than its size, so the server replaces this with a call to a child
// process that has memory and time limits (see cmd/quarry extract-pdf).
var PDF = PDFInProcess

// PDFInProcess extracts a PDF's text in this process.
func PDFInProcess(b []byte) (string, error) { return pdfText(b) }

func pdfText(b []byte) (text string, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.New("the parser could not read this file")
		}
	}()
	r, err := pdf.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return "", err
	}
	var out strings.Builder
	for i := 1; i <= r.NumPage(); i++ {
		p := r.Page(i)
		if p.V.IsNull() {
			continue
		}
		rows, err := p.GetTextByRow()
		if err != nil {
			return "", err
		}
		for _, row := range rows {
			if out.Len() > MaxTextBytes {
				break
			}
			for j, w := range row.Content {
				if j > 0 {
					out.WriteByte(' ')
				}
				out.WriteString(w.S)
			}
			out.WriteByte('\n')
		}
		out.WriteString("\n")
		if out.Len() > MaxTextBytes {
			break
		}
	}
	return out.String(), nil
}

func openZip(b []byte) (*zip.Reader, error) {
	z, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return nil, err
	}
	var total uint64
	for _, f := range z.File {
		total += f.UncompressedSize64
	}
	if total > maxUnzipped {
		return nil, ErrTooLarge
	}
	return z, nil
}

// part streams the XML of one part of an Office file, without reading the
// part into memory.
type part struct {
	rc io.ReadCloser
	d  *xml.Decoder
	// since counts the bytes read for the token being decoded.
	since int
	// err is a read error other than the part's end: a damaged file.
	err error
}

var errTokenTooLarge = errors.New("an XML token is too large")

func openPart(f *zip.File) (*part, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	p := &part{rc: rc}
	p.d = xml.NewDecoder(p)
	return p, nil
}

// Read feeds the decoder, refusing to give one token more than maxToken
// bytes. The decoder reads through a small buffer, so the count is off by
// at most its size.
func (p *part) Read(b []byte) (int, error) {
	if p.since >= maxToken {
		return 0, errTokenTooLarge
	}
	if len(b) > maxToken-p.since {
		b = b[:maxToken-p.since]
	}
	n, err := p.rc.Read(b)
	p.since += n
	if err != nil && err != io.EOF {
		p.err = err
	}
	return n, err
}

// Token returns the next token; it ends with an error at the part's end
// or at a token too large.
func (p *part) Token() (xml.Token, error) {
	p.since = 0
	return p.d.Token()
}

// Close closes the part, returning the read error that ended it early, if
// any; a token too large is not one, the text before it is kept.
func (p *part) Close() error {
	p.rc.Close()
	return p.err
}

// office reads the text runs of the parts whose names start with prefixes,
// in name order (so slide2 precedes slide10 only when padded; good enough).
func office(prefixes ...string) extractor {
	return func(b []byte) (string, error) {
		z, err := openZip(b)
		if err != nil {
			return "", err
		}
		var parts []*zip.File
		for _, f := range z.File {
			for _, p := range prefixes {
				if strings.HasPrefix(f.Name, p) && strings.HasSuffix(f.Name, ".xml") {
					parts = append(parts, f)
					break
				}
			}
		}
		sort.Slice(parts, func(i, j int) bool { return naturalLess(parts[i].Name, parts[j].Name) })
		var out strings.Builder
		for _, f := range parts {
			p, err := openPart(f)
			if err != nil {
				return "", err
			}
			xmlRuns(&out, p, "t", "p")
			if err := p.Close(); err != nil {
				return "", err
			}
			out.WriteString("\n\n")
			if out.Len() > MaxTextBytes {
				break
			}
		}
		return out.String(), nil
	}
}

// xmlRuns writes the text of elements named text to out, starting a new
// line at each element named para, until the part ends or out passes
// MaxTextBytes.
func xmlRuns(out *strings.Builder, p *part, text, para string) {
	in := false
	for {
		tok, err := p.Token()
		if err != nil {
			return
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == text {
				in = true
			} else if t.Name.Local == "tab" {
				out.WriteByte('\t')
			}
		case xml.EndElement:
			if t.Name.Local == text {
				in = false
			} else if t.Name.Local == para {
				out.WriteByte('\n')
			}
		case xml.CharData:
			if in {
				out.Write(t)
				if out.Len() > MaxTextBytes {
					return
				}
			}
		}
	}
}

// xlsx reads shared strings and inline values sheet by sheet, a row per line,
// with dates as dates (dateStyles).
func xlsx(b []byte) (string, error) {
	z, err := openZip(b)
	if err != nil {
		return "", err
	}
	var shared []string
	var sheets []*zip.File
	for _, f := range z.File {
		switch {
		case f.Name == "xl/sharedStrings.xml":
			p, err := openPart(f)
			if err != nil {
				return "", err
			}
			shared = sharedStrings(p)
			if err := p.Close(); err != nil {
				return "", err
			}
		case strings.HasPrefix(f.Name, "xl/worksheets/sheet") && strings.HasSuffix(f.Name, ".xml"):
			sheets = append(sheets, f)
		}
	}
	sort.Slice(sheets, func(i, j int) bool { return naturalLess(sheets[i].Name, sheets[j].Name) })
	var out strings.Builder
	dates := readDateStyles(z)
	for _, f := range sheets {
		full, err := sheet(f, shared, dates, &out)
		if err != nil {
			return "", err
		}
		if full {
			break
		}
	}
	return out.String(), nil
}

// sheet writes one worksheet's rows to out, a row per line; full says the
// text reached MaxTextBytes.
func sheet(f *zip.File, shared []string, dates dateStyles, out *strings.Builder) (full bool, err error) {
	d, err := openPart(f)
	if err != nil {
		return false, err
	}
	defer func() {
		if cerr := d.Close(); err == nil {
			err = cerr
		}
	}()
	var cellType, style string
	var inV bool
	var row []string
	rowBytes := 0
	for {
		tok, err := d.Token()
		if err != nil {
			break
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "c":
				cellType, style = attr(t, "t"), attr(t, "s")
			case "v", "t":
				inV = true
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "v", "t":
				inV = false
			case "row":
				if len(row) > 0 {
					out.WriteString(strings.Join(row, "\t"))
					out.WriteByte('\n')
				}
				row, rowBytes = row[:0], 0
			}
		case xml.CharData:
			if !inV {
				continue
			}
			v := string(t)
			switch cellType {
			case "s":
				var i int
				if _, err := fmt.Sscan(v, &i); err == nil && i >= 0 && i < len(shared) {
					v = shared[i]
				}
			case "", "n":
				v = dates.text(style, v)
			}
			// A shared string may be referenced many times; stop once the
			// sheet's text passes the cap instead of expanding them all.
			if out.Len()+rowBytes+len(v) > MaxTextBytes {
				if len(row) > 0 {
					out.WriteString(strings.Join(row, "\t"))
				}
				return true, nil
			}
			rowBytes += len(v) + 1
			row = append(row, v)
		}
	}
	out.WriteString("\n")
	return false, nil
}

func sharedStrings(d *part) []string {
	var out []string
	var cur strings.Builder
	inT := false
	for {
		tok, err := d.Token()
		if err != nil {
			return out
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "si" {
				cur.Reset()
			} else if t.Name.Local == "t" {
				inT = true
			}
		case xml.EndElement:
			if t.Name.Local == "t" {
				inT = false
			} else if t.Name.Local == "si" {
				out = append(out, cur.String())
			}
		case xml.CharData:
			if inT && cur.Len() < MaxTextBytes {
				cur.Write(t)
			}
		}
	}
}

// naturalLess orders "slide2.xml" before "slide10.xml".
func naturalLess(a, b string) bool {
	for a != "" && b != "" {
		da, db := digits(a), digits(b)
		if da != "" && db != "" {
			if len(da) != len(db) {
				return len(da) < len(db)
			}
			if da != db {
				return da < db
			}
			a, b = a[len(da):], b[len(db):]
			continue
		}
		if a[0] != b[0] {
			return a[0] < b[0]
		}
		a, b = a[1:], b[1:]
	}
	return len(a) < len(b)
}

func digits(s string) string {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return s[:i]
}
