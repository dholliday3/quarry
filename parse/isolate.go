package parse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

// PDF parsing can run in a child process: a crafted PDF can make the parser
// allocate far more than its size, and a child with a memory and time limit
// fails alone instead of taking its parent down.
const (
	DefaultPDFMemory  = 1 << 30
	DefaultPDFTimeout = 60 * time.Second
)

// The child's limits, which SetPDFLimits changes before IsolatePDF.
var (
	pdfMemoryLimit = DefaultPDFMemory
	pdfTimeout     = DefaultPDFTimeout
)

// SetPDFLimits sets the PDF child's memory and time limits (the
// parse.pdf_* settings). Call it before IsolatePDF.
func SetPDFLimits(memory int, timeout time.Duration) {
	pdfMemoryLimit, pdfTimeout = memory, timeout
}

// childLimits passes the child its memory limit and MaxFileBytes, which
// it cannot read from settings it never loads: "memory,maxFile".
const childLimits = "PDF_CHILD_LIMITS"

// IsolatePDF makes PDF run this program again as a child, with args, for
// each file. The program must answer those args by calling PDFChild.
func IsolatePDF(args ...string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	timeout, limits := pdfTimeout, fmt.Sprintf("%s=%d,%d", childLimits, pdfMemoryLimit, MaxFileBytes)
	PDF = func(b []byte) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, self, args...)
		cmd.Env = []string{"PATH=/usr/bin:/bin", limits}
		cmd.Stdin = bytes.NewReader(b)
		var out, stderr bytes.Buffer
		cmd.Stdout = &limitedWriter{w: &out, n: MaxTextBytes + 1}
		cmd.Stderr = &limitedWriter{w: &stderr, n: 4096}
		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return "", errors.New("the parser took too long on this file")
			}
			return "", errors.New("the parser could not read this file within its memory limit")
		}
		return out.String(), nil
	}
	return nil
}

// PDFChild is the child's work: it reads a PDF on stdin, under a memory
// limit, and writes its text to stdout.
func PDFChild() error {
	memory, maxFile := DefaultPDFMemory, DefaultMaxFileBytes
	if v := os.Getenv(childLimits); v != "" {
		m, f, _ := strings.Cut(v, ",")
		var err1, err2 error
		memory, err1 = strconv.Atoi(m)
		maxFile, err2 = strconv.Atoi(f)
		if err1 != nil || err2 != nil {
			return fmt.Errorf("bad %s %q", childLimits, v)
		}
	}
	limitMemory(uint64(memory))
	debug.SetMemoryLimit(int64(memory / 2))
	b, err := io.ReadAll(io.LimitReader(os.Stdin, int64(maxFile)+1))
	if err != nil {
		return err
	}
	if len(b) > maxFile {
		return ErrTooLarge
	}
	text, err := PDFInProcess(b)
	if err != nil {
		return err
	}
	_, err = fmt.Fprint(os.Stdout, text)
	return err
}

type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if len(p) > l.n {
		p = p[:l.n]
	}
	l.n -= len(p)
	l.w.Write(p)
	return len(p), nil
}
