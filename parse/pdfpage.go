package parse

import (
	"math"
	"strings"

	"github.com/ledongthuc/pdf"
)

// A PDF draws glyphs at places; it seldom says where a word or a line ends.
// pdfPage follows where each run of text starts and ends, and puts a line
// break where the next one starts off its baseline and a space where it
// starts a gap away. The library's own row and plain text readers do not:
// they split a word at each kerning pair, or join words a gap alone parts.

const (
	// wordGap is the gap, in font sizes, that parts two words: more than
	// kerning, less than the narrowest space.
	wordGap = 0.15
	// lineShift is how far off the baseline, in font sizes, text is on
	// another line: more than a superscript, less than the tightest leading.
	lineShift = 0.5
	// maxSaved is how deep q may nest, and maxWidths how many widths a font
	// may list, repeats included: far more than any real file needs, so a
	// crafted one can't use up the parser's memory or time.
	maxSaved  = 10_000
	maxWidths = 1 << 20
)

// affine maps (x, y) to (a*x + c*y + e, b*x + d*y + f), as PDF matrices do.
type affine struct{ a, b, c, d, e, f float64 }

// then is m followed by n.
func (m affine) then(n affine) affine {
	return affine{
		m.a*n.a + m.b*n.c, m.a*n.b + m.b*n.d,
		m.c*n.a + m.d*n.c, m.c*n.b + m.d*n.d,
		m.e*n.a + m.f*n.c + n.e, m.e*n.b + m.f*n.d + n.f,
	}
}

func shift(x, y float64) affine { return affine{1, 0, 0, 1, x, y} }

// pdfState is what q saves and Q restores of the graphics state.
type pdfState struct {
	ctm                               affine
	font                              *pdfFont
	size, charSpace, wordSpace, scale float64
	leading                           float64
}

type pdfPage struct {
	pdfState
	saved      []pdfState
	text, line affine // Tm and Tlm
	page       pdf.Page
	fonts      map[string]*pdfFont
	// Where the last run of text ended, and its size, once there is one.
	endX, endY, endSize float64
	begun               bool
	// guessed: the font does not say how wide that run was, so where it
	// ended is not known. moved: text was put somewhere else since.
	guessed, moved bool
	out            *strings.Builder
	spaceWritten   bool
}

// pageText adds a page's text to out, stopping once it passes MaxTextBytes.
func pageText(p pdf.Page, out *strings.Builder) {
	origin := shift(0, 0)
	w := &pdfPage{pdfState: pdfState{ctm: origin, scale: 1}, text: origin, line: origin,
		page: p, fonts: map[string]*pdfFont{}, out: out}
	if contents := p.V.Key("Contents"); !contents.IsNull() {
		pdf.Interpret(contents, w.op)
	}
}

// operands is how many operands each operator that matters here takes.
var operands = map[string]int{"cm": 6, "Tm": 6, "Td": 2, "TD": 2, "Tf": 2, "Tc": 1, "Tw": 1, "Tz": 1, "TL": 1,
	"Tj": 1, "TJ": 1, "'": 1, `"`: 3, "q": 0, "Q": 0, "BT": 0, "T*": 0}

// op runs one operator of the page's content, ignoring those that move no
// text and those without the operands they need.
func (w *pdfPage) op(stk *pdf.Stack, op string) {
	args := make([]pdf.Value, stk.Len())
	for i := len(args) - 1; i >= 0; i-- {
		args[i] = stk.Pop()
	}
	need, ok := operands[op]
	if !ok || len(args) < need {
		return
	}
	args = args[len(args)-need:]
	num := func(i int) float64 { return args[i].Float64() }
	switch op {
	case "q":
		if len(w.saved) < maxSaved {
			w.saved = append(w.saved, w.pdfState)
		}
	case "Q":
		if n := len(w.saved); n > 0 {
			w.pdfState, w.saved = w.saved[n-1], w.saved[:n-1]
		}
	case "cm":
		w.ctm = affine{num(0), num(1), num(2), num(3), num(4), num(5)}.then(w.ctm)
	case "BT":
		w.text, w.line, w.moved = shift(0, 0), shift(0, 0), true
	case "Tm":
		w.moved = true
		w.line = affine{num(0), num(1), num(2), num(3), num(4), num(5)}
		w.text = w.line
	case "Td":
		w.nextLine(num(0), num(1))
	case "TD":
		w.leading = -num(1)
		w.nextLine(num(0), num(1))
	case "T*":
		w.nextLine(0, -w.leading)
	case "Tf":
		w.font, w.size = w.fontNamed(args[0].Name()), num(1)
	case "Tc":
		w.charSpace = num(0)
	case "Tw":
		w.wordSpace = num(0)
	case "Tz":
		w.scale = num(0) / 100
	case "TL":
		w.leading = num(0)
	case "Tj":
		w.show(args[0].RawString())
	case "'":
		w.nextLine(0, -w.leading)
		w.show(args[0].RawString())
	case `"`:
		w.wordSpace, w.charSpace = num(0), num(1)
		w.nextLine(0, -w.leading)
		w.show(args[2].RawString())
	case "TJ":
		for i := range args[0].Len() {
			if v := args[0].Index(i); v.Kind() == pdf.String {
				w.show(v.RawString())
			} else {
				w.advance(-v.Float64() / 1000 * w.size)
			}
		}
	}
}

func (w *pdfPage) nextLine(x, y float64) {
	w.line = shift(x, y).then(w.line)
	w.text, w.moved = w.line, true
}

// advance moves along the baseline by x, before horizontal scaling.
func (w *pdfPage) advance(x float64) { w.text = shift(x*w.scale, 0).then(w.text) }

// show writes one string and moves past it.
func (w *pdfPage) show(raw string) {
	if raw == "" || w.out.Len() > MaxTextBytes {
		return
	}
	if w.font == nil { // none was set; its text is still text
		w.font = w.fontNamed("")
	}
	s := w.font.enc.Decode(raw)
	at := w.text.then(w.ctm)
	size := math.Abs(w.size) * math.Sqrt(math.Abs(at.a*at.d-at.b*at.c))
	switch {
	case !w.begun:
	case w.newLine(at, size):
		w.write("\n")
	case w.gapBefore(at, size):
		w.write(" ")
	}
	w.write(s)
	glyphs, spaces, width, known := w.font.measure(raw)
	w.advance(width/1000*w.size + glyphs*w.charSpace + spaces*w.wordSpace)
	w.guessed, w.moved = !known, false
	end := w.text.then(w.ctm)
	w.endX, w.endY, w.endSize, w.begun = end.e, end.f, size, true
}

// offset is how far text starting at at is from where the last ended, along
// and off its baseline, in the page's units.
func (w *pdfPage) offset(at affine) (along, off float64) {
	dx, dy := at.e-w.endX, at.f-w.endY
	l := math.Hypot(at.a, at.b)
	if l == 0 {
		return 0, 0
	}
	return (dx*at.a + dy*at.b) / l, (dy*at.a - dx*at.b) / l
}

func (w *pdfPage) newLine(at affine, size float64) bool {
	_, off := w.offset(at)
	return math.Abs(off) > lineShift*max(size, w.endSize)
}

// gapBefore says whether a space parts at from the text before it: it starts
// past a gap, or back along the line (another column, or text drawn right
// to left). Text put in place after a run whose end is not known counts as a
// word of its own: most programs that place text piece by piece place words.
func (w *pdfPage) gapBefore(at affine, size float64) bool {
	if w.guessed && w.moved {
		return true
	}
	along, _ := w.offset(at)
	return along > wordGap*size || along < -lineShift*size
}

// write adds text, never a space after a space.
func (w *pdfPage) write(s string) {
	if s == "" || (w.spaceWritten && s == " ") {
		return
	}
	w.out.WriteString(s)
	last := s[len(s)-1]
	w.spaceWritten = last == ' ' || last == '\n'
}

// pdfFont decodes and measures the strings shown in one font.
type pdfFont struct {
	enc pdf.TextEncoding
	// wide fonts (Type0) take two bytes to a glyph.
	wide bool
	// widths of glyphs, in thousandths of the font size, by code; other is
	// that of a code not in it.
	widths map[int]float64
	other  float64
}

// unknownWidth is about the average glyph's, for one whose font gives no
// width, as PDF's standard fonts may not.
const unknownWidth = 500

func (w *pdfPage) fontNamed(name string) *pdfFont {
	if f, ok := w.fonts[name]; ok {
		return f
	}
	src := w.page.Font(name)
	f := &pdfFont{enc: src.Encoder(), widths: map[int]float64{}, other: unknownWidth}
	w.fonts[name] = f
	f.readWidths(src)
	return f
}

// readWidths reads the widths of a font's glyphs. Damaged ones leave the rest
// unknown: they say where text goes, not what it is.
func (f *pdfFont) readWidths(src pdf.Font) {
	defer func() { _ = recover() }()
	if src.V.Key("Subtype").Name() == "Type0" {
		f.wide = true
		f.cidWidths(src.V.Key("DescendantFonts").Index(0))
		return
	}
	unit := 1.0
	if m := src.V.Key("FontMatrix"); m.Len() == 6 { // Type3
		unit = m.Index(0).Float64() * 1000
	}
	first := src.FirstChar()
	for i, width := range src.Widths() {
		f.widths[first+i] = width * unit
	}
}

// cidWidths reads a Type0 font's widths: its W array holds runs of either
// "first [w1 w2 ...]" or "first last w".
func (f *pdfFont) cidWidths(d pdf.Value) {
	f.other = 1000
	if dw := d.Key("DW"); !dw.IsNull() {
		f.other = dw.Float64()
	}
	runs, listed := d.Key("W"), 0
	for i := 0; i+1 < runs.Len() && listed < maxWidths; {
		first, next := int(runs.Index(i).Int64()), runs.Index(i+1)
		if next.Kind() == pdf.Array {
			for j := range next.Len() {
				f.widths[first+j] = next.Index(j).Float64()
			}
			listed += next.Len()
			i += 2
			continue
		}
		width := runs.Index(i + 2).Float64()
		for c := max(first, 0); c <= min(int(next.Int64()), 0xFFFF); c++ {
			f.widths[c] = width
			listed++
		}
		i += 3
	}
}

// measure counts a string's glyphs and one-byte spaces, and adds up its
// glyphs' widths in thousandths of the font size. known is false when the
// font gives no width for one of them.
func (f *pdfFont) measure(raw string) (glyphs, spaces, width float64, known bool) {
	step := 1
	known = true
	if f.wide {
		step = 2
	}
	for i := 0; i+step <= len(raw); i += step {
		code := int(raw[i])
		if f.wide {
			code = code<<8 | int(raw[i+1])
		} else if code == ' ' {
			spaces++
		}
		glyphs++
		if w, ok := f.widths[code]; ok {
			width += w
		} else {
			width += f.other
			known = known && f.wide // which always gives a default
		}
	}
	return glyphs, spaces, width, known
}
