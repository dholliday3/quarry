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
	"time"
)

// PDF parsing can run in a child process: a crafted PDF can make the parser
// allocate far more than its size, and a child with a memory and time limit
// fails alone instead of taking its parent down.
const (
	pdfMemoryLimit = 1 << 30
	pdfTimeout     = 60 * time.Second
)

// IsolatePDF makes PDF run this program again as a child, with args, for
// each file. The program must answer those args by calling PDFChild.
func IsolatePDF(args ...string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	PDF = func(b []byte) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), pdfTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, self, args...)
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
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
	limitMemory(pdfMemoryLimit)
	debug.SetMemoryLimit(pdfMemoryLimit / 2)
	b, err := io.ReadAll(io.LimitReader(os.Stdin, MaxFileBytes+1))
	if err != nil {
		return err
	}
	if len(b) > MaxFileBytes {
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
