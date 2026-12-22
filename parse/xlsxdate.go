package parse

import (
	"archive/zip"
	"encoding/xml"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// A workbook stores a date as a count of days, and only the cell's style
// says it is one. dateStyles reads those styles, so dates are indexed as a
// reader would type them, not as 46357.

// dateStyle is what a number format shows of a date.
type dateStyle struct{ date, clock bool }

// dateStyles are a workbook's cell styles that show a date or a time, by
// the index cells name them with. epoch is the workbook's day 0.
type dateStyles struct {
	byIndex map[string]dateStyle
	epoch   time.Time
}

func readDateStyles(z *zip.Reader) dateStyles {
	out := dateStyles{byIndex: map[string]dateStyle{}, epoch: time.Date(1899, 12, 30, 0, 0, 0, 0, time.UTC)}
	custom := map[string]string{}
	inCells, n := false, 0
	eachStart(z, "xl/styles.xml", func(t xml.StartElement) {
		switch t.Name.Local {
		case "numFmt":
			custom[attr(t, "numFmtId")] = attr(t, "formatCode")
		case "cellXfs":
			inCells = true
		case "cellStyles":
			inCells = false
		case "xf":
			if !inCells {
				return
			}
			if s := styleOf(attr(t, "numFmtId"), custom); s != (dateStyle{}) {
				out.byIndex[strconv.Itoa(n)] = s
			}
			n++
		}
	})
	eachStart(z, "xl/workbook.xml", func(t xml.StartElement) {
		if v := attr(t, "date1904"); t.Name.Local == "workbookPr" && (v == "1" || v == "true") {
			out.epoch = time.Date(1904, 1, 1, 0, 0, 0, 0, time.UTC)
		}
	})
	return out
}

// eachStart calls f with each start element of a part, if the file has it.
// A damaged part leaves dates as numbers; it hides no text.
func eachStart(z *zip.Reader, name string, f func(xml.StartElement)) {
	for _, file := range z.File {
		if file.Name != name {
			continue
		}
		p, err := openPart(file)
		if err != nil {
			return
		}
		defer p.Close()
		for {
			tok, err := p.Token()
			if err != nil {
				return
			}
			if t, ok := tok.(xml.StartElement); ok {
				f(t)
			}
		}
	}
}

func attr(t xml.StartElement, name string) string {
	for _, a := range t.Attr {
		if a.Name.Local == name {
			return a.Value
		}
	}
	return ""
}

// literals are the parts of a number format shown as they are, and its
// colours and locales.
var literals = regexp.MustCompile(`"[^"]*"|\\.|\[[^\]]*\]`)

// styleOf reads a number format: a built-in one by its id (ECMA-376 part 1,
// 18.8.30), else its code. Elapsed times ([h]:mm) are not dates.
func styleOf(id string, custom map[string]string) dateStyle {
	switch id {
	case "14", "15", "16", "17":
		return dateStyle{date: true}
	case "18", "19", "20", "21", "45", "47":
		return dateStyle{clock: true}
	case "22":
		return dateStyle{date: true, clock: true}
	}
	code := strings.ToLower(custom[id])
	if strings.Contains(code, "[h") || strings.Contains(code, "[m") || strings.Contains(code, "[s") {
		return dateStyle{}
	}
	code = literals.ReplaceAllString(code, "")
	clock := strings.ContainsAny(code, "hs")
	return dateStyle{date: strings.ContainsAny(code, "yd") || (strings.Contains(code, "m") && !clock), clock: clock}
}

// text writes a numeric cell's value as the date or time its style shows,
// and one of any other style as a plain number; one out of a date's range
// stays as it is.
func (d dateStyles) text(style, value string) string {
	s, ok := d.byIndex[style]
	if !ok {
		return plainNumber(value)
	}
	days, err := strconv.ParseFloat(value, 64)
	if err != nil || days < 0 || days >= 2958466 { // the year 10000
		return value
	}
	whole := math.Floor(days)
	at := d.epoch.AddDate(0, 0, int(whole)).Add(time.Duration(math.Round((days-whole)*86400)) * time.Second)
	clock := "15:04"
	if at.Second() != 0 {
		clock = "15:04:05"
	}
	switch {
	case s.date && s.clock:
		return at.Format("2006-01-02 " + clock)
	case s.date:
		return at.Format("2006-01-02")
	}
	return at.Format(clock)
}

// plainNumber writes a number stored as 12000.0 or 1.2E7, as some programs
// do, the way a sheet shows it: 12000 and 12000000, to the 15 digits a sheet
// keeps. Any other value stays as it is.
func plainNumber(value string) string {
	n, err := strconv.ParseFloat(value, 64)
	if err != nil || !strings.ContainsAny(value, ".eE") || math.Abs(n) >= 1e21 || (n != 0 && math.Abs(n) < 1e-9) {
		return value
	}
	n, _ = strconv.ParseFloat(strconv.FormatFloat(n, 'g', 15, 64), 64)
	return strconv.FormatFloat(n, 'f', -1, 64)
}
