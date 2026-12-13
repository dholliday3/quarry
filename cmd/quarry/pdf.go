package main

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

	"github.com/dholliday3/quarry/parse"
)

// PDF parsing runs in a child process: a crafted PDF can make the parser
// allocate far more than its size, and a child with a memory and time limit
// fails alone instead of taking the server down.
const (
	pdfMemoryLimit = 1 << 30
	pdfTimeout     = 60 * time.Second
)

// isolatePDF makes parse.PDF run `quarry extract-pdf` in a child process.
func isolatePDF() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	parse.PDF = func(b []byte) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), pdfTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, self, "extract-pdf")
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
		cmd.Stdin = bytes.NewReader(b)
		var out, stderr bytes.Buffer
		cmd.Stdout = &limitedWriter{w: &out, n: parse.MaxTextBytes + 1}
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

// extractPDF is the child: it reads a PDF on stdin and writes its text.
func extractPDF() error {
	limitMemory(pdfMemoryLimit)
	debug.SetMemoryLimit(pdfMemoryLimit / 2)
	b, err := io.ReadAll(io.LimitReader(os.Stdin, parse.MaxFileBytes+1))
	if err != nil {
		return err
	}
	if len(b) > parse.MaxFileBytes {
		return parse.ErrTooLarge
	}
	text, err := parse.PDFInProcess(b)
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
