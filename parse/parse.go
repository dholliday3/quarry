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
	"unicode/utf8"

	"github.com/ledongthuc/pdf"
	"golang.org/x/net/html"
)

const (
	// MaxFileBytes is the largest file Quarry reads.
	MaxFileBytes = 25 << 20
	// MaxTextBytes caps the text kept from one document.
	MaxTextBytes = 4 << 20
	// maxUnzipped caps what an Office file may expand to.
	maxUnzipped = 200 << 20
)

var ErrTooLarge = errors.New("file is too large")

type extractor func([]byte) (string, error)

var byExt = map[string]extractor{}

func init() {
	for _, e := range []string{"md", "markdown", "mdx", "txt", "text", "rst", "csv", "tsv", "json", "yaml", "yml", "log"} {
		byExt[e] = plain
	}
	byExt["html"], byExt["htm"] = htmlText, htmlText
	byExt["pdf"] = pdfText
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
func Normalize(text string) string {
	text = strings.ToValidUTF8(text, "�")
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	var b strings.Builder
	blank := 0
	for _, l := range lines {
		l = strings.TrimRight(l, " \t")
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
	out := b.String()
	if len(out) > MaxTextBytes {
		out = out[:MaxTextBytes]
		for !utf8.ValidString(out) {
			out = out[:len(out)-1]
		}
	}
	return out
}

func plain(b []byte) (string, error) { return string(b), nil }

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
			}
		}
	}
}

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

func readZipFile(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(io.LimitReader(rc, maxUnzipped))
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
			data, err := readZipFile(f)
			if err != nil {
				return "", err
			}
			out.WriteString(xmlRuns(data, "t", "p"))
			out.WriteString("\n\n")
		}
		return out.String(), nil
	}
}

// xmlRuns concatenates the text of elements named text, starting a new line
// at each element named para.
func xmlRuns(data []byte, text, para string) string {
	d := xml.NewDecoder(bytes.NewReader(data))
	var out strings.Builder
	in := false
	for {
		tok, err := d.Token()
		if err != nil {
			return out.String()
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
			}
		}
	}
}

// xlsx reads shared strings and inline values sheet by sheet, a row per line.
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
			data, err := readZipFile(f)
			if err != nil {
				return "", err
			}
			shared = sharedStrings(data)
		case strings.HasPrefix(f.Name, "xl/worksheets/sheet") && strings.HasSuffix(f.Name, ".xml"):
			sheets = append(sheets, f)
		}
	}
	sort.Slice(sheets, func(i, j int) bool { return naturalLess(sheets[i].Name, sheets[j].Name) })
	var out strings.Builder
	for _, f := range sheets {
		data, err := readZipFile(f)
		if err != nil {
			return "", err
		}
		d := xml.NewDecoder(bytes.NewReader(data))
		var cellType string
		var inV bool
		var row []string
		for {
			tok, err := d.Token()
			if err != nil {
				break
			}
			switch t := tok.(type) {
			case xml.StartElement:
				switch t.Name.Local {
				case "c":
					cellType = ""
					for _, a := range t.Attr {
						if a.Name.Local == "t" {
							cellType = a.Value
						}
					}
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
					row = row[:0]
				}
			case xml.CharData:
				if !inV {
					continue
				}
				v := string(t)
				if cellType == "s" {
					var i int
					if _, err := fmt.Sscan(v, &i); err == nil && i >= 0 && i < len(shared) {
						v = shared[i]
					}
				}
				row = append(row, v)
			}
		}
		out.WriteString("\n")
	}
	return out.String(), nil
}

func sharedStrings(data []byte) []string {
	d := xml.NewDecoder(bytes.NewReader(data))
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
			if inT {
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
